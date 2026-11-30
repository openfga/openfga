// Package sqlite implements adapter.Resolver for the SQLite tuple schema, which
// stores the subject in discrete columns (user_object_type, user_object_id,
// user_relation) rather than the packed _user column Postgres/MySQL use.
package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/adapter/ast"
	"github.com/openfga/openfga/pkg/tuple"
)

// DBTX abstracts *sql.DB and *sql.Tx.
type DBTX interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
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

// resolveUnconditionalDirect compiles the rewrite into a single EXISTS query whose HAVING counts
// the matching tuples per leaf. See the Postgres adapter for the rationale on per-leaf scoping.
func (a *Adapter) resolveUnconditionalDirect(
	ctx context.Context,
	storeID string,
	sub ast.Subproblem,
	subjectID string,
	objectIDs []string,
) (bool, []adapter.TupleRow, error) {
	var sb strings.Builder
	args := make([]any, 0, 4+2*len(sub.Rewrite))

	sb.WriteString("SELECT EXISTS (\n  SELECT 1\n  FROM tuple\n  WHERE store = ?")
	args = append(args, storeID)
	sb.WriteString("\n    AND object_type = ?")
	args = append(args, sub.ObjectType)
	sb.WriteString("\n    AND object_id IN (")
	writeStringList(&sb, &args, objectIDs)
	sb.WriteString(")\n    AND relation IN (")
	writeStringList(&sb, &args, collectDirectRelations(sub))
	sb.WriteString(")\n    AND (condition_name IS NULL OR condition_name = '')\n  GROUP BY object_id\n  HAVING ")
	if err := writeHavingExpr(&sb, &args, sub, subjectID, 0); err != nil {
		return false, nil, err
	}
	sb.WriteString("\n)")

	var exists int
	if err := a.db.QueryRowContext(ctx, sb.String(), args...).Scan(&exists); err != nil {
		return false, nil, err
	}
	return exists == 1, nil, nil
}

// resolveConditionedDirect gathers the candidate tuples so the engine can evaluate CEL and the set
// operations in-process. TupleRow.ObjectID carries the matched subject id ("*" for a wildcard).
func (a *Adapter) resolveConditionedDirect(
	ctx context.Context,
	storeID string,
	sub ast.Subproblem,
	subjectID string,
	objectIDs []string,
) (bool, []adapter.TupleRow, error) {
	leaves := collectDirectLeaves(sub, subjectID)
	if len(leaves) == 0 {
		return false, nil, nil
	}

	var sb strings.Builder
	args := make([]any, 0, 2+len(objectIDs)+5*len(leaves))
	sb.WriteString("SELECT user_object_id, relation, COALESCE(condition_name, ''), condition_context\nFROM tuple\nWHERE store = ?")
	args = append(args, storeID)
	sb.WriteString("\n  AND object_type = ?")
	args = append(args, sub.ObjectType)
	sb.WriteString("\n  AND object_id IN (")
	writeStringList(&sb, &args, objectIDs)
	sb.WriteString(")\n  AND (")
	for i, l := range leaves {
		if i > 0 {
			sb.WriteString(" OR ")
		}
		sb.WriteString("(relation = ? AND user_object_type = ? AND user_object_id = ? AND user_relation = ?")
		args = append(args, l.relation, l.subjType, l.subjID, l.subjRel)
		if l.condition == "" {
			sb.WriteString(" AND (condition_name IS NULL OR condition_name = ''))")
			continue
		}
		sb.WriteString(" AND condition_name = ?)")
		args = append(args, l.condition)
	}
	sb.WriteString(")")

	rows, err := a.db.QueryContext(ctx, sb.String(), args...)
	if err != nil {
		return false, nil, err
	}
	defer rows.Close()

	var results []adapter.TupleRow
	for rows.Next() {
		var row adapter.TupleRow
		if err := rows.Scan(&row.ObjectID, &row.Relation, &row.ConditionName, &row.ConditionCtx); err != nil {
			return false, nil, err
		}
		results = append(results, row)
	}
	if err := rows.Err(); err != nil {
		return false, nil, err
	}
	return len(results) > 0, results, nil
}

// directLeaf is the (relation, subject columns, condition) a This/Computed node reads.
type directLeaf struct {
	relation  string
	subjType  string
	subjID    string
	subjRel   string
	condition string
}

// subjectCols resolves a node's subject match columns. A wildcard edge (SubjectType "<type>:*")
// matches user_object_id "*"; otherwise the id is the request's subjectID.
func subjectCols(node *ast.RewriteNode, subjectID string) (typ, id, rel string) {
	if t, ok := strings.CutSuffix(node.SubjectType, ":"+tuple.Wildcard); ok {
		return t, tuple.Wildcard, ""
	}
	return node.SubjectType, subjectID, node.SubjectRelation
}

func directRelationOf(sub ast.Subproblem, node *ast.RewriteNode) (string, bool) {
	switch node.Kind {
	case ast.RewriteThis:
		return sub.ObjectRelation, true
	case ast.RewriteComputed:
		return node.Relation, true
	default:
		return "", false
	}
}

func collectDirectLeaves(sub ast.Subproblem, subjectID string) []directLeaf {
	seen := make(map[directLeaf]struct{}, len(sub.Rewrite))
	leaves := make([]directLeaf, 0, len(sub.Rewrite))
	for i := range sub.Rewrite {
		n := &sub.Rewrite[i]
		rel, ok := directRelationOf(sub, n)
		if !ok {
			continue
		}
		typ, id, subjRel := subjectCols(n, subjectID)
		l := directLeaf{relation: rel, subjType: typ, subjID: id, subjRel: subjRel, condition: n.Condition}
		if _, dup := seen[l]; dup {
			continue
		}
		seen[l] = struct{}{}
		leaves = append(leaves, l)
	}
	return leaves
}

func collectDirectRelations(sub ast.Subproblem) []string {
	seen := make(map[string]struct{}, len(sub.Rewrite))
	rels := make([]string, 0, len(sub.Rewrite))
	for i := range sub.Rewrite {
		rel, ok := directRelationOf(sub, &sub.Rewrite[i])
		if !ok {
			continue
		}
		if _, dup := seen[rel]; !dup {
			seen[rel] = struct{}{}
			rels = append(rels, rel)
		}
	}
	return rels
}

// writeHavingExpr compiles sub.Rewrite[idx] into a boolean SQL HAVING clause.
func writeHavingExpr(sb *strings.Builder, args *[]any, sub ast.Subproblem, subjectID string, idx int32) error {
	if idx < 0 || int(idx) >= len(sub.Rewrite) {
		return fmt.Errorf("rewrite index %d out of bounds", idx)
	}
	node := &sub.Rewrite[idx]
	switch node.Kind {
	case ast.RewriteConstTrue:
		sb.WriteString("1")
		return nil

	case ast.RewriteThis, ast.RewriteComputed:
		rel, _ := directRelationOf(sub, node)
		typ, id, subjRel := subjectCols(node, subjectID)
		sb.WriteString("COUNT(*) FILTER (WHERE relation = ? AND user_object_type = ? AND user_object_id = ? AND user_relation = ?) > 0")
		*args = append(*args, rel, typ, id, subjRel)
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

func writeJoinedChildren(sb *strings.Builder, args *[]any, sub ast.Subproblem, subjectID string, children []int32, sep string) error {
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

// writeStringList writes `?, ?, ...` for vals and appends them to args.
func writeStringList(sb *strings.Builder, args *[]any, vals []string) {
	for i, v := range vals {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteByte('?')
		*args = append(*args, v)
	}
}
