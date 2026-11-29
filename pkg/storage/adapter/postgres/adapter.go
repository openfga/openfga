package postgres

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/openfga/openfga/pkg/storage/adapter"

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
	sub Subproblem,
	subjectID string,
	objectIDs ...string,
) (bool, []TupleRow, error) {
	if len(objectIDs) == 0 || len(sub.Rewrite) == 0 {
		return false, nil, nil
	}

	if sub.HasConditions() {
		return a.resolveConditionedDirect(ctx, sub, subjectID, objectIDs)
	}
	return a.resolveUnconditionalDirect(ctx, sub, subjectID, objectIDs)
}

// resolveUnconditionalDirect builds and executes a single-scan aggregate query:
//
//	SELECT EXISTS (
//	    SELECT 1 FROM tuples t
//	    WHERE t.object_type = $1
//	      AND t.object_id = ANY($4)
//	      AND t.relation = ANY($6)
//	      AND t.user_type = $2
//	      AND t.user_id = $3
//	      AND t.user_relation = $5
//	      AND t.condition_name IS NULL
//	    GROUP BY t.object_id
//	    HAVING <compiled AST predicate>
//	)
func (a *Adapter) resolveUnconditionalDirect(
	ctx context.Context,
	sub Subproblem,
	subjectID string,
	objectIDs []string,
) (bool, []TupleRow, error) {
	rels := collectDirectRelations(sub)
	args := make([]any, 0, 6+len(rels))
	args = append(
		args,
		sub.ObjectType,      // $1
		sub.SubjectType,     // $2
		subjectID,           // $3
		objectIDs,           // $4
		sub.SubjectRelation, // $5
		rels,                // $6
	)

	var sb strings.Builder
	sb.WriteString("SELECT EXISTS (\n")
	sb.WriteString("  SELECT 1\n")
	sb.WriteString("  FROM tuples t\n")
	sb.WriteString("  WHERE t.object_type = $1\n")
	sb.WriteString("    AND t.object_id = ANY($4)\n")
	sb.WriteString("    AND t.relation = ANY($6)\n")
	sb.WriteString("    AND t.user_type = $2\n")
	sb.WriteString("    AND t.user_id = $3\n")
	sb.WriteString("    AND t.user_relation = $5\n")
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
	sub Subproblem,
	subjectID string,
	objectIDs []string,
) (bool, []TupleRow, error) {
	rels := collectDirectRelations(sub)

	const query = `
SELECT t.object_id, t.relation, t.condition_name, t.condition_context
FROM tuples t
WHERE t.object_type = $1
  AND t.object_id = ANY($4)
  AND t.relation = ANY($6)
  AND t.user_type = $2
  AND t.user_id = $3
  AND t.user_relation = $5`

	rows, err := a.db.Query(
		ctx,
		query,
		sub.ObjectType,      // $1
		sub.SubjectType,     // $2
		subjectID,           // $3
		objectIDs,           // $4
		sub.SubjectRelation, // $5
		rels,                // $6
	)
	if err != nil {
		return false, nil, err
	}
	defer rows.Close()

	var results []TupleRow
	for rows.Next() {
		var (
			row      TupleRow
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
	sub Subproblem,
	idx int32,
) error {
	if idx < 0 || int(idx) >= len(sub.Rewrite) {
		return fmt.Errorf("rewrite index %d out of bounds", idx)
	}

	node := &sub.Rewrite[idx]
	switch node.Kind {
	case RewriteThis:
		*args = append(*args, sub.ObjectRelation)
		sb.WriteString("COUNT(*) FILTER (WHERE t.relation = $")
		sb.WriteString(strconv.Itoa(len(*args)))
		sb.WriteString(") > 0")
		return nil

	case RewriteComputed:
		*args = append(*args, node.Relation)
		sb.WriteString("COUNT(*) FILTER (WHERE t.relation = $")
		sb.WriteString(strconv.Itoa(len(*args)))
		sb.WriteString(") > 0")
		return nil

	case RewriteUnion:
		return writeJoinedChildren(sb, args, sub, node.Children, " OR ")

	case RewriteIntersection:
		return writeJoinedChildren(sb, args, sub, node.Children, " AND ")

	case RewriteExclusion:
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
	sub Subproblem,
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
func collectDirectRelations(sub Subproblem) []string {
	seen := make(map[string]struct{}, len(sub.Rewrite))
	rels := make([]string, 0, len(sub.Rewrite))

	for i := range sub.Rewrite {
		n := &sub.Rewrite[i]
		var rel string
		switch n.Kind {
		case RewriteThis:
			rel = sub.ObjectRelation
		case RewriteComputed:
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

