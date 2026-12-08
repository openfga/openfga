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

var _ adapter.Solver = (*Adapter)(nil)

type Adapter struct {
	db DBTX
}

func NewAdapter(db DBTX) *Adapter {
	return &Adapter{db: db}
}

func (a *Adapter) Solve(
	ctx context.Context,
	storeID string,
	subp ast.Subproblem,
	subjectID string,
	objectIDs ...string,
) (bool, []adapter.TupleRow, error) {
	if len(objectIDs) == 0 || len(subp.Rewrite) == 0 {
		return false, nil, nil
	}

	if subp.HasConditions {
		return a.resolveConditionedDirect(ctx, storeID, subp, subjectID, objectIDs)
	}
	return a.resolveUnconditionalDirect(ctx, storeID, subp, subjectID, objectIDs)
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

// resolveUnconditionalDirect runs the aggregate EXISTS query: each This/Computed leaf becomes a
// COUNT(*) FILTER on its (relation, _user) pair and HAVING combines them. The per-leaf FILTER (not
// the permissive WHERE pre-filter) enforces legality, so a stale wildcard tuple is not miscounted.
func (a *Adapter) resolveUnconditionalDirect(
	ctx context.Context,
	storeID string,
	subp ast.Subproblem,
	subjectID string,
	objectIDs []string,
) (bool, []adapter.TupleRow, error) {
	rels, users := collectDirectFilters(subp, subjectID)
	args := make([]any, 0, 5+2*len(subp.Rewrite))
	args = append(
		args,
		storeID,         // $1
		subp.ObjectType, // $2
		objectIDs,       // $3
		rels,            // $4
		users,           // $5
	)

	var sb strings.Builder
	sb.WriteString(unconditionalPrefix)
	if err := writeHavingExpr(&sb, &args, subp, subjectID, 0); err != nil {
		return false, nil, err
	}
	sb.WriteString("\n)")

	var matched bool
	if err := a.db.QueryRow(ctx, sb.String(), args...).Scan(&matched); err != nil {
		return false, nil, err
	}
	return matched, nil, nil
}

// conditionedPrefix is the static head of the row-gathering query. Each direct leaf contributes an
// OR'd `(relation, _user, condition)` clause, so a tuple admitted by one leaf can't satisfy another
// (e.g. a stale wildcard, or a condition meant for a different relation).
const conditionedPrefix = `SELECT t._user, t.relation, COALESCE(t.condition_name, ''), t.condition_context
FROM tuple t
WHERE t.store = $1
  AND t.object_type = $2
  AND t.object_id = ANY($3)
  AND (`

// resolveConditionedDirect gathers candidate tuples so the engine can evaluate CEL and apply the
// set operations in-process. TupleRow.ObjectID carries the matched subject id ("*" for a wildcard),
// the discriminator the engine needs to bind a row back to its leaf.
func (a *Adapter) resolveConditionedDirect(
	ctx context.Context,
	storeID string,
	subp ast.Subproblem,
	subjectID string,
	objectIDs []string,
) (bool, []adapter.TupleRow, error) {
	query, args := buildConditionedQuery(storeID, subp, subjectID, objectIDs)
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
func directRelation(subp ast.Subproblem, node *ast.RewriteNode) (string, bool) {
	switch node.Kind {
	case ast.RewriteThis:
		return subp.ObjectRelation, true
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
func buildConditionedQuery(storeID string, subp ast.Subproblem, subjectID string, objectIDs []string) (string, []any) {
	leaves := collectDirectLeaves(subp, subjectID)
	if len(leaves) == 0 {
		return "", nil
	}

	args := make([]any, 0, 3+3*len(leaves))
	args = append(args, storeID, subp.ObjectType, objectIDs) // $1, $2, $3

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
func collectDirectLeaves(subp ast.Subproblem, subjectID string) []directLeaf {
	seen := make(map[directLeaf]struct{}, len(subp.Rewrite))
	leaves := make([]directLeaf, 0, len(subp.Rewrite))
	for i := range subp.Rewrite {
		n := &subp.Rewrite[i]
		rel, ok := directRelation(subp, n)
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
func collectDirectFilters(subp ast.Subproblem, subjectID string) (rels, users []string) {
	seenRel := make(map[string]struct{}, len(subp.Rewrite))
	seenUser := make(map[string]struct{}, len(subp.Rewrite))

	for i := range subp.Rewrite {
		n := &subp.Rewrite[i]
		rel, ok := directRelation(subp, n)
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

// writeHavingExpr compiles subp.Rewrite[idx] into a boolean SQL HAVING clause.
func writeHavingExpr(
	sb *strings.Builder,
	args *[]any,
	subp ast.Subproblem,
	subjectID string,
	idx int32,
) error {
	if idx < 0 || int(idx) >= len(subp.Rewrite) {
		return fmt.Errorf("rewrite index %d out of bounds", idx)
	}

	node := &subp.Rewrite[idx]
	switch node.Kind {
	case ast.RewriteConstTrue:
		sb.WriteString("TRUE")
		return nil

	case ast.RewriteThis, ast.RewriteComputed:
		rel, _ := directRelation(subp, node)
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
		return writeJoinedChildren(sb, args, subp, subjectID, node.Children, " OR ")

	case ast.RewriteIntersection:
		return writeJoinedChildren(sb, args, subp, subjectID, node.Children, " AND ")

	case ast.RewriteExclusion:
		if len(node.Children) != 2 {
			return fmt.Errorf("exclusion requires exactly 2 children, got %d", len(node.Children))
		}
		sb.WriteByte('(')
		if err := writeHavingExpr(sb, args, subp, subjectID, node.Children[0]); err != nil {
			return err
		}
		sb.WriteString(" AND NOT ")
		if err := writeHavingExpr(sb, args, subp, subjectID, node.Children[1]); err != nil {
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
	subp ast.Subproblem,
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
		if err := writeHavingExpr(sb, args, subp, subjectID, childIdx); err != nil {
			return err
		}
	}
	sb.WriteByte(')')
	return nil
}
