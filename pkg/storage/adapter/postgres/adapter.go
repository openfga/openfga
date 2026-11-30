package postgres

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/adapter/ast"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DBTX abstracts *pgx.Conn, *pgxpool.Pool, and pgx.Tx.
type DBTX interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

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

// resolveUnconditionalDirect builds and executes a single-scan aggregate query:
//
//	SELECT EXISTS (
//	    SELECT 1 FROM tuples t
//	    WHERE t.store = $1
//	      AND t.object_type = $2
//	      AND t.object_id = ANY($5)
//	      AND t.relation = ANY($7)
//	      AND t.user_type = $3
//	      AND t.user_id = $4
//	      AND t.user_relation = $6
//	      AND t.condition_name IS NULL
//	    GROUP BY t.object_id
//	    HAVING <compiled AST predicate>
//	)
func (a *Adapter) resolveUnconditionalDirect(
	ctx context.Context,
	storeID string,
	sub ast.Subproblem,
	subjectID string,
	objectIDs []string,
) (bool, []adapter.TupleRow, error) {
	rels := collectDirectRelations(sub)
	args := make([]any, 0, 7+len(rels))
	args = append(
		args,
		storeID,             // $1
		sub.ObjectType,      // $2
		sub.SubjectType,     // $3
		subjectID,           // $4
		objectIDs,           // $5
		sub.SubjectRelation, // $6
		rels,                // $7
	)

	var sb strings.Builder
	sb.WriteString("SELECT EXISTS (\n")
	sb.WriteString("  SELECT 1\n")
	sb.WriteString("  FROM tuples t\n")
	sb.WriteString("  WHERE t.store = $1\n")
	sb.WriteString("    AND t.object_type = $2\n")
	sb.WriteString("    AND t.object_id = ANY($5)\n")
	sb.WriteString("    AND t.relation = ANY($7)\n")
	sb.WriteString("    AND t.user_type = $3\n")
	sb.WriteString("    AND t.user_id = $4\n")
	sb.WriteString("    AND t.user_relation = $6\n")
	sb.WriteString("    AND t.condition_name IS NULL\n")
	sb.WriteString("  GROUP BY t.object_id\n")
	sb.WriteString("  HAVING ")

	if err := writeHavingExpr(&sb, &args, sub, 0); err != nil {
		return false, nil, err
	}
	sb.WriteString("\n)")

	var matched bool
	err := a.db.QueryRow(ctx, sb.String(), args...).Scan(&matched)
	if err != nil {
		return false, nil, err
	}
	return matched, nil, nil
}

// resolveConditionedDirect fetches all matching tuples for the candidate
// relations so conditions and set operations can be evaluated in-process.
func (a *Adapter) resolveConditionedDirect(
	ctx context.Context,
	storeID string,
	sub ast.Subproblem,
	subjectID string,
	objectIDs []string,
) (bool, []adapter.TupleRow, error) {
	rels := collectDirectRelations(sub)

	const query = `
SELECT t.object_id, t.relation, t.condition_name, t.condition_context
FROM tuples t
WHERE t.store = $1
  AND t.object_type = $2
  AND t.object_id = ANY($5)
  AND t.relation = ANY($7)
  AND t.user_type = $3
  AND t.user_id = $4
  AND t.user_relation = $6`

	rows, err := a.db.Query(
		ctx,
		query,
		storeID,             // $1
		sub.ObjectType,      // $2
		sub.SubjectType,     // $3
		subjectID,           // $4
		objectIDs,           // $5
		sub.SubjectRelation, // $6
		rels,                // $7
	)
	if err != nil {
		return false, nil, err
	}
	defer rows.Close()

	var results []adapter.TupleRow
	for rows.Next() {
		var (
			row      adapter.TupleRow
			condName *string
		)
		err := rows.Scan(
			&row.ObjectID,
			&row.Relation,
			&condName,
			&row.ConditionCtx,
		)
		if err != nil {
			return false, nil, err
		}
		if condName != nil {
			row.ConditionName = *condName
		}
		results = append(results, row)
	}
	if err := rows.Err(); err != nil {
		return false, nil, err
	}

	return len(results) > 0, results, nil
}

// writeHavingExpr compiles sub.Rewrite[idx] into a boolean SQL HAVING clause.
func writeHavingExpr(
	sb *strings.Builder,
	args *[]any,
	sub ast.Subproblem,
	idx int32,
) error {
	if idx < 0 || int(idx) >= len(sub.Rewrite) {
		return fmt.Errorf("rewrite index %d out of bounds", idx)
	}

	node := &sub.Rewrite[idx]
	switch node.Kind {
	case ast.RewriteThis:
		*args = append(*args, sub.ObjectRelation)
		sb.WriteString("COUNT(*) FILTER (WHERE t.relation = $")
		sb.WriteString(strconv.Itoa(len(*args)))
		sb.WriteString(") > 0")
		return nil

	case ast.RewriteComputed:
		*args = append(*args, node.Relation)
		sb.WriteString("COUNT(*) FILTER (WHERE t.relation = $")
		sb.WriteString(strconv.Itoa(len(*args)))
		sb.WriteString(") > 0")
		return nil

	case ast.RewriteUnion:
		return writeJoinedChildren(sb, args, sub, node.Children, " OR ")

	case ast.RewriteIntersection:
		return writeJoinedChildren(sb, args, sub, node.Children, " AND ")

	case ast.RewriteExclusion:
		if len(node.Children) < 2 {
			return fmt.Errorf("exclusion requires at least 2 children")
		}
		sb.WriteByte('(')
		if err := writeHavingExpr(sb, args, sub, node.Children[0]); err != nil {
			return err
		}
		sb.WriteString(" AND NOT (")
		err := writeJoinedChildren(sb, args, sub, node.Children[1:], " OR ")
		if err != nil {
			return err
		}
		sb.WriteString("))")
		return nil

	default:
		return fmt.Errorf("unsupported direct rewrite kind: %d", node.Kind)
	}
}

func writeJoinedChildren(
	sb *strings.Builder,
	args *[]any,
	sub ast.Subproblem,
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
		if err := writeHavingExpr(sb, args, sub, childIdx); err != nil {
			return err
		}
	}
	sb.WriteByte(')')
	return nil
}

// collectDirectRelations gathers unique relation names referenced in Rewrite.
func collectDirectRelations(sub ast.Subproblem) []string {
	seen := make(map[string]struct{}, len(sub.Rewrite))
	rels := make([]string, 0, len(sub.Rewrite))

	for i := range sub.Rewrite {
		n := &sub.Rewrite[i]
		var rel string
		switch n.Kind {
		case ast.RewriteThis:
			rel = sub.ObjectRelation
		case ast.RewriteComputed:
			rel = n.Relation
		default:
			continue
		}
		if _, ok := seen[rel]; !ok {
			seen[rel] = struct{}{}
			rels = append(rels, rel)
		}
	}
	return rels
}
