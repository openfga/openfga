package postgres

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/adapter/ast"
	"github.com/openfga/openfga/pkg/tuple"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DBTX abstracts *pgx.Conn, *pgxpool.Pool, and pgx.Tx.
type DBTX interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

var _ adapter.Resolver = (*Adapter)(nil)

type Adapter struct {
	db DBTX
}

func NewAdapter(db DBTX) *Adapter {
	return &Adapter{db: db}
}

func (a *Adapter) Resolve(
	ctx context.Context,
	storeID string,
	sub ast.Subproblem,
	subjectID string,
	objectIDs ...string,
) (bool, []adapter.TupleRow, error) {
	if len(objectIDs) == 0 || len(sub.Rewrite) == 0 {
		return false, nil, nil
	}

	if sub.HasConditions() {
		return a.resolveConditionedDirect(ctx, storeID, sub, subjectID, objectIDs)
	}
	return a.resolveUnconditionalDirect(ctx, storeID, sub, subjectID, objectIDs)
}

// unconditionalPrefix is the static head of the single-scan aggregate query.
// Only the HAVING predicate, compiled from the rewrite AST, is dynamic.
const unconditionalPrefix = `SELECT EXISTS (
  SELECT 1
  FROM tuple t
  WHERE t.store = $1
    AND t.object_type = $2
    AND t.object_id = ANY($3)
    AND t.relation = ANY($4)
    AND t._user = ANY($5)
    AND (t.condition_name IS NULL OR t.condition_name = '')
  GROUP BY t.object_id
  HAVING `

// resolveUnconditionalDirect builds and executes the aggregate EXISTS query.
// Each This/Computed leaf becomes a COUNT(*) FILTER on its (relation, _user)
// pair, which scopes a wildcard _user to only the edge that allows it; the set
// operators combine those per-leaf booleans in the HAVING clause.
//
// The WHERE's `_user = ANY(...)` is only a permissive pre-filter (the union of
// all leaf subjects) and does NOT enforce legality on its own — the per-leaf
// FILTER does. This matters because model changes do not retro-invalidate
// tuples: e.g. narrowing `editor: [user:*]` to `editor: [user]` leaves a stale
// `#editor@user:*` row that the broad pre-filter still returns, but the editor
// leaf's `_user = <type>:<id>` FILTER correctly refuses to count it.
func (a *Adapter) resolveUnconditionalDirect(
	ctx context.Context,
	storeID string,
	sub ast.Subproblem,
	subjectID string,
	objectIDs []string,
) (bool, []adapter.TupleRow, error) {
	rels, users := collectDirectFilters(sub, subjectID)
	args := make([]any, 0, 5+2*len(sub.Rewrite))
	args = append(
		args,
		storeID,        // $1
		sub.ObjectType, // $2
		objectIDs,      // $3
		rels,           // $4
		users,          // $5
	)

	var sb strings.Builder
	sb.WriteString(unconditionalPrefix)
	if err := writeHavingExpr(&sb, &args, sub, subjectID, 0); err != nil {
		return false, nil, err
	}
	sb.WriteString("\n)")

	var matched bool
	if err := a.db.QueryRow(ctx, sb.String(), args...).Scan(&matched); err != nil {
		return false, nil, err
	}
	return matched, nil, nil
}

// conditionedPrefix is the static head of the row-gathering query. Each direct
// leaf contributes an OR'd `(relation, _user, condition)` clause, so a row is
// returned only for a leaf that actually admits its relation, subject, and
// condition name — pairing them prevents a tuple admitted by one leaf from
// satisfying another (e.g. a stale wildcard, or a condition meant for a
// different relation).
const conditionedPrefix = `SELECT t._user, t.relation, COALESCE(t.condition_name, ''), t.condition_context
FROM tuple t
WHERE t.store = $1
  AND t.object_type = $2
  AND t.object_id = ANY($3)
  AND (`

// resolveConditionedDirect gathers the candidate tuples so the engine can
// evaluate CEL and apply the set operations in-process. TupleRow.ObjectID
// carries the matched subject id ("*" for a wildcard), the discriminator the
// engine needs to bind a row back to its leaf.
func (a *Adapter) resolveConditionedDirect(
	ctx context.Context,
	storeID string,
	sub ast.Subproblem,
	subjectID string,
	objectIDs []string,
) (bool, []adapter.TupleRow, error) {
	query, args := buildConditionedQuery(storeID, sub, subjectID, objectIDs)
	if query == "" {
		return false, nil, nil
	}

	rows, err := a.db.Query(ctx, query, args...)
	if err != nil {
		return false, nil, err
	}
	defer rows.Close()

	var results []adapter.TupleRow
	for rows.Next() {
		var (
			row     adapter.TupleRow
			userStr string
		)
		if err := rows.Scan(
			&userStr,
			&row.Relation,
			&row.ConditionName,
			&row.ConditionCtx,
		); err != nil {
			return false, nil, err
		}
		// ObjectID carries the subject id ("*" for a wildcard); the object is
		// fixed per request, so the subject is the useful discriminator.
		_, row.ObjectID, _ = tuple.ToUserParts(userStr)
		results = append(results, row)
	}
	if err := rows.Err(); err != nil {
		return false, nil, err
	}

	return len(results) > 0, results, nil
}

// directRelation returns the tuple relation a This or Computed node matches on,
// and whether node is such a direct leaf.
func directRelation(sub ast.Subproblem, node *ast.RewriteNode) (string, bool) {
	switch node.Kind {
	case ast.RewriteThis:
		return sub.ObjectRelation, true
	case ast.RewriteComputed:
		return node.Relation, true
	default:
		return "", false
	}
}

// subjectValue composes the _user value a direct leaf matches. A wildcard edge
// (SubjectType ending in ":*") matches the literal "<type>:*"; otherwise the
// value is "<type>:<id>" with an optional "#<relation>" userset suffix.
func subjectValue(node *ast.RewriteNode, subjectID string) string {
	if strings.HasSuffix(node.SubjectType, ":*") {
		return node.SubjectType
	}
	u := node.SubjectType + ":" + subjectID
	if node.SubjectRelation != "" {
		u += "#" + node.SubjectRelation
	}
	return u
}

// directLeaf is the (relation, _user, condition) triple a This/Computed node
// reads. The conditioned path pairs all three in the WHERE.
type directLeaf struct {
	relation  string
	user      string
	condition string
}

// buildConditionedQuery renders the row-gathering query and its positional
// args. It returns ("", nil) when the Subproblem has no direct leaves.
func buildConditionedQuery(storeID string, sub ast.Subproblem, subjectID string, objectIDs []string) (string, []any) {
	leaves := collectDirectLeaves(sub, subjectID)
	if len(leaves) == 0 {
		return "", nil
	}

	args := make([]any, 0, 3+3*len(leaves))
	args = append(args, storeID, sub.ObjectType, objectIDs) // $1, $2, $3

	var sb strings.Builder
	sb.WriteString(conditionedPrefix)
	for i, l := range leaves {
		if i > 0 {
			sb.WriteString(" OR ")
		}
		args = append(args, l.relation)
		relPos := strconv.Itoa(len(args))
		args = append(args, l.user)
		usrPos := strconv.Itoa(len(args))
		sb.WriteString("(t.relation = $")
		sb.WriteString(relPos)
		sb.WriteString(" AND t._user = $")
		sb.WriteString(usrPos)
		if l.condition == "" {
			sb.WriteString(" AND (t.condition_name IS NULL OR t.condition_name = ''))")
			continue
		}
		args = append(args, l.condition)
		sb.WriteString(" AND t.condition_name = $")
		sb.WriteString(strconv.Itoa(len(args)))
		sb.WriteByte(')')
	}
	sb.WriteByte(')')
	return sb.String(), args
}

// collectDirectLeaves gathers the distinct direct leaves for the conditioned
// path's per-leaf WHERE clauses.
func collectDirectLeaves(sub ast.Subproblem, subjectID string) []directLeaf {
	seen := make(map[directLeaf]struct{}, len(sub.Rewrite))
	leaves := make([]directLeaf, 0, len(sub.Rewrite))
	for i := range sub.Rewrite {
		n := &sub.Rewrite[i]
		rel, ok := directRelation(sub, n)
		if !ok {
			continue
		}
		l := directLeaf{relation: rel, user: subjectValue(n, subjectID), condition: n.Condition}
		if _, dup := seen[l]; dup {
			continue
		}
		seen[l] = struct{}{}
		leaves = append(leaves, l)
	}
	return leaves
}

// collectDirectFilters gathers the distinct relation and _user values across
// every direct leaf, for the WHERE clause's ANY() pre-filters.
func collectDirectFilters(sub ast.Subproblem, subjectID string) (rels, users []string) {
	seenRel := make(map[string]struct{}, len(sub.Rewrite))
	seenUser := make(map[string]struct{}, len(sub.Rewrite))

	for i := range sub.Rewrite {
		n := &sub.Rewrite[i]
		rel, ok := directRelation(sub, n)
		if !ok {
			continue
		}
		if _, dup := seenRel[rel]; !dup {
			seenRel[rel] = struct{}{}
			rels = append(rels, rel)
		}
		u := subjectValue(n, subjectID)
		if _, dup := seenUser[u]; !dup {
			seenUser[u] = struct{}{}
			users = append(users, u)
		}
	}
	return rels, users
}

// writeHavingExpr compiles sub.Rewrite[idx] into a boolean SQL HAVING clause.
func writeHavingExpr(
	sb *strings.Builder,
	args *[]any,
	sub ast.Subproblem,
	subjectID string,
	idx int32,
) error {
	if idx < 0 || int(idx) >= len(sub.Rewrite) {
		return fmt.Errorf("rewrite index %d out of bounds", idx)
	}

	node := &sub.Rewrite[idx]
	switch node.Kind {
	case ast.RewriteThis, ast.RewriteComputed:
		rel, _ := directRelation(sub, node)
		*args = append(*args, rel)
		relPos := strconv.Itoa(len(*args))
		*args = append(*args, subjectValue(node, subjectID))
		usrPos := strconv.Itoa(len(*args))
		sb.WriteString("COUNT(*) FILTER (WHERE t.relation = $")
		sb.WriteString(relPos)
		sb.WriteString(" AND t._user = $")
		sb.WriteString(usrPos)
		sb.WriteString(") > 0")
		return nil

	case ast.RewriteUnion:
		return writeJoinedChildren(sb, args, sub, subjectID, node.Children, " OR ")

	case ast.RewriteIntersection:
		return writeJoinedChildren(sb, args, sub, subjectID, node.Children, " AND ")

	case ast.RewriteExclusion:
		if len(node.Children) != 2 {
			return fmt.Errorf("exclusion requires exactly 2 children, got %d", len(node.Children))
		}
		sb.WriteByte('(')
		if err := writeHavingExpr(sb, args, sub, subjectID, node.Children[0]); err != nil {
			return err
		}
		sb.WriteString(" AND NOT ")
		if err := writeHavingExpr(sb, args, sub, subjectID, node.Children[1]); err != nil {
			return err
		}
		sb.WriteByte(')')
		return nil

	default:
		return fmt.Errorf("unsupported direct rewrite kind: %d", node.Kind)
	}
}

func writeJoinedChildren(
	sb *strings.Builder,
	args *[]any,
	sub ast.Subproblem,
	subjectID string,
	children []int32,
	sep string,
) error {
	if len(children) == 0 {
		return fmt.Errorf("set operator requires at least 1 child")
	}
	sb.WriteByte('(')
	for i, childIdx := range children {
		if i > 0 {
			sb.WriteString(sep)
		}
		if err := writeHavingExpr(sb, args, sub, subjectID, childIdx); err != nil {
			return err
		}
	}
	sb.WriteByte(')')
	return nil
}
