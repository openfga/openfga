// Package sqlite implements adapter.Solver for the SQLite tuple schema, which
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

// resolveUnconditionalDirect compiles the rewrite into a single EXISTS query whose HAVING counts
// the matching tuples per leaf. See the Postgres adapter for the rationale on per-leaf scoping.
//
// Subject columns the leaves agree on are hoisted into the WHERE pre-filter (see computeColumnPins)
// and omitted from each per-leaf FILTER; columns that vary across leaves (e.g. user_object_id when
// a wildcard leaf sits beside a concrete one) stay in the FILTER so rows are counted per leaf.
func (a *Adapter) resolveUnconditionalDirect(
	ctx context.Context,
	storeID string,
	subp ast.Subproblem,
	subjectID string,
	objectIDs []string,
) (bool, []adapter.TupleRow, error) {
	query, args, err := buildUnconditionalQuery(storeID, subp, subjectID, objectIDs)
	if err != nil {
		return false, nil, err
	}
	if query == "" {
		return false, nil, nil
	}

	var exists int
	if err := a.db.QueryRowContext(ctx, query, args...).Scan(&exists); err != nil {
		return false, nil, err
	}
	return exists == 1, nil, nil
}

// buildUnconditionalDirect compiles the EXISTS/GROUP BY/HAVING query. It returns an empty query when
// the rewrite has no direct leaves (nothing this adapter can affirm by counting tuples).
func buildUnconditionalQuery(storeID string, subp ast.Subproblem, subjectID string, objectIDs []string) (string, []any, error) {
	leaves := collectDirectLeaves(subp, subjectID)
	if len(leaves) == 0 {
		return "", nil, nil
	}
	pins := computeColumnPins(leaves)

	var sb strings.Builder
	args := make([]any, 0, 4+2*len(subp.Rewrite))

	sb.WriteString("SELECT EXISTS (\n  SELECT 1\n  FROM tuple\n  WHERE store = ?")
	args = append(args, storeID)
	sb.WriteString("\n    AND object_type = ?")
	args = append(args, subp.ObjectType)
	sb.WriteString("\n    AND object_id IN (")
	writeStringList(&sb, &args, objectIDs)
	sb.WriteByte(')')
	const indent = "\n    AND "
	writeWhereColumn(&sb, &args, indent, "relation", pins.relations)
	writeWhereColumn(&sb, &args, indent, "user_object_type", pins.types)
	writeWhereColumn(&sb, &args, indent, "user_object_id", pins.ids)
	writeWhereColumn(&sb, &args, indent, "user_relation", pins.userRels)
	sb.WriteString("\n    AND (condition_name IS NULL OR condition_name = '')\n  GROUP BY object_id\n  HAVING ")
	if err := writeHavingExpr(&sb, &args, subp, subjectID, pins, 0); err != nil {
		return "", nil, err
	}
	sb.WriteString("\n)")
	return sb.String(), args, nil
}

// resolveConditionedDirect gathers the candidate tuples so the engine can evaluate CEL and the set
// operations in-process. TupleRow.ObjectID carries the matched subject id ("*" for a wildcard).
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

	rows, err := a.db.QueryContext(ctx, query, args...)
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

// buildConditionedQuery compiles the row-gathering query. It returns an empty query when the rewrite
// has no direct leaves. Subject columns shared by every leaf are hoisted into the WHERE pre-filter;
// per-leaf OR terms carry only the columns that vary plus the leaf's condition predicate.
func buildConditionedQuery(storeID string, subp ast.Subproblem, subjectID string, objectIDs []string) (string, []any) {
	leaves := collectDirectLeaves(subp, subjectID)
	if len(leaves) == 0 {
		return "", nil
	}
	pins := computeColumnPins(leaves)

	var sb strings.Builder
	args := make([]any, 0, 2+len(objectIDs)+5*len(leaves))
	sb.WriteString("SELECT user_object_id, relation, COALESCE(condition_name, ''), condition_context\nFROM tuple\nWHERE store = ?")
	args = append(args, storeID)
	sb.WriteString("\n  AND object_type = ?")
	args = append(args, subp.ObjectType)
	sb.WriteString("\n  AND object_id IN (")
	writeStringList(&sb, &args, objectIDs)
	sb.WriteByte(')')
	const indent = "\n  AND "
	writeWhereColumn(&sb, &args, indent, "relation", pins.relations)
	writeWhereColumn(&sb, &args, indent, "user_object_type", pins.types)
	writeWhereColumn(&sb, &args, indent, "user_object_id", pins.ids)
	writeWhereColumn(&sb, &args, indent, "user_relation", pins.userRels)
	sb.WriteString("\n  AND (")
	for i, l := range leaves {
		if i > 0 {
			sb.WriteString(" OR ")
		}
		writeConditionedTerm(&sb, &args, pins, l)
	}
	sb.WriteByte(')')
	return sb.String(), args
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

func directRelationOf(subp ast.Subproblem, node *ast.RewriteNode) (string, bool) {
	switch node.Kind {
	case ast.RewriteThis:
		return subp.ObjectRelation, true
	case ast.RewriteComputed:
		return node.Relation, true
	default:
		return "", false
	}
}

func collectDirectLeaves(subp ast.Subproblem, subjectID string) []directLeaf {
	seen := make(map[directLeaf]struct{}, len(subp.Rewrite))
	leaves := make([]directLeaf, 0, len(subp.Rewrite))
	for i := range subp.Rewrite {
		n := &subp.Rewrite[i]
		rel, ok := directRelationOf(subp, n)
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

// columnPins holds the distinct subject-column values the direct leaves require. A column with a
// single distinct value is "pinned": written once into the WHERE pre-filter and dropped from every
// per-leaf predicate, where it would be redundant. A column with several values (e.g. user_object_id
// when a wildcard leaf sits beside a concrete one) is kept in each per-leaf predicate so a row is
// attributed to the correct leaf.
type columnPins struct {
	relations []string
	types     []string
	ids       []string
	userRels  []string
}

func (p columnPins) pinRelation() bool { return len(p.relations) == 1 }
func (p columnPins) pinType() bool     { return len(p.types) == 1 }
func (p columnPins) pinID() bool       { return len(p.ids) == 1 }
func (p columnPins) pinUserRel() bool  { return len(p.userRels) == 1 }

func computeColumnPins(leaves []directLeaf) columnPins {
	var p columnPins
	seenRel := make(map[string]struct{}, len(leaves))
	seenType := make(map[string]struct{}, len(leaves))
	seenID := make(map[string]struct{}, len(leaves))
	seenUserRel := make(map[string]struct{}, len(leaves))
	for _, l := range leaves {
		addDistinct(&p.relations, seenRel, l.relation)
		addDistinct(&p.types, seenType, l.subjType)
		addDistinct(&p.ids, seenID, l.subjID)
		addDistinct(&p.userRels, seenUserRel, l.subjRel)
	}
	return p
}

func addDistinct(dst *[]string, seen map[string]struct{}, v string) {
	if _, ok := seen[v]; ok {
		return
	}
	seen[v] = struct{}{}
	*dst = append(*dst, v)
}

// writeWhereColumn appends an equality (single value) or IN (multiple values) predicate for a
// pinned subject column. An empty value set writes nothing.
func writeWhereColumn(sb *strings.Builder, args *[]any, indent, col string, vals []string) {
	switch len(vals) {
	case 0:
		return
	case 1:
		sb.WriteString(indent)
		sb.WriteString(col)
		sb.WriteString(" = ?")
		*args = append(*args, vals[0])
	default:
		sb.WriteString(indent)
		sb.WriteString(col)
		sb.WriteString(" IN (")
		writeStringList(sb, args, vals)
		sb.WriteByte(')')
	}
}

// writeHavingExpr compiles subp.Rewrite[idx] into a boolean SQL HAVING clause.
func writeHavingExpr(sb *strings.Builder, args *[]any, subp ast.Subproblem, subjectID string, pins columnPins, idx int32) error {
	if idx < 0 || int(idx) >= len(subp.Rewrite) {
		return fmt.Errorf("rewrite index %d out of bounds", idx)
	}
	node := &subp.Rewrite[idx]
	switch node.Kind {
	case ast.RewriteConstTrue:
		sb.WriteString("1")
		return nil

	case ast.RewriteThis, ast.RewriteComputed:
		rel, _ := directRelationOf(subp, node)
		typ, id, subjRel := subjectCols(node, subjectID)
		writeLeafFilter(sb, args, pins, rel, typ, id, subjRel)
		return nil

	case ast.RewriteUnion:
		return writeJoinedChildren(sb, args, subp, subjectID, pins, node.Children, " OR ")

	case ast.RewriteIntersection:
		return writeJoinedChildren(sb, args, subp, subjectID, pins, node.Children, " AND ")

	case ast.RewriteExclusion:
		if len(node.Children) != 2 {
			return fmt.Errorf("exclusion requires exactly 2 children, got %d", len(node.Children))
		}
		sb.WriteByte('(')
		if err := writeHavingExpr(sb, args, subp, subjectID, pins, node.Children[0]); err != nil {
			return err
		}
		sb.WriteString(" AND NOT ")
		if err := writeHavingExpr(sb, args, subp, subjectID, pins, node.Children[1]); err != nil {
			return err
		}
		sb.WriteByte(')')
		return nil

	default:
		return fmt.Errorf("unsupported direct rewrite kind: %d", node.Kind)
	}
}

// writeLeafFilter emits the per-leaf COUNT(*) FILTER for a This/Computed node, listing only the
// subject columns that vary across leaves. Pinned columns are enforced by the WHERE pre-filter, so
// when every column is pinned the FILTER collapses to a plain COUNT(*) > 0.
func writeLeafFilter(sb *strings.Builder, args *[]any, pins columnPins, rel, typ, id, subjRel string) {
	n := 0
	emit := func(col, val string) {
		if n == 0 {
			sb.WriteString("COUNT(*) FILTER (WHERE ")
		} else {
			sb.WriteString(" AND ")
		}
		sb.WriteString(col)
		sb.WriteString(" = ?")
		*args = append(*args, val)
		n++
	}
	if !pins.pinRelation() {
		emit("relation", rel)
	}
	if !pins.pinType() {
		emit("user_object_type", typ)
	}
	if !pins.pinID() {
		emit("user_object_id", id)
	}
	if !pins.pinUserRel() {
		emit("user_relation", subjRel)
	}
	if n == 0 {
		sb.WriteString("COUNT(*) > 0")
		return
	}
	sb.WriteString(") > 0")
}

// writeConditionedTerm emits one OR term of the conditioned gather query: the leaf's varying subject
// columns (pinned columns are hoisted into the WHERE pre-filter) followed by its condition predicate.
func writeConditionedTerm(sb *strings.Builder, args *[]any, pins columnPins, l directLeaf) {
	sb.WriteByte('(')
	n := 0
	emit := func(col, val string) {
		if n > 0 {
			sb.WriteString(" AND ")
		}
		sb.WriteString(col)
		sb.WriteString(" = ?")
		*args = append(*args, val)
		n++
	}
	if !pins.pinRelation() {
		emit("relation", l.relation)
	}
	if !pins.pinType() {
		emit("user_object_type", l.subjType)
	}
	if !pins.pinID() {
		emit("user_object_id", l.subjID)
	}
	if !pins.pinUserRel() {
		emit("user_relation", l.subjRel)
	}
	if n > 0 {
		sb.WriteString(" AND ")
	}
	if l.condition == "" {
		sb.WriteString("(condition_name IS NULL OR condition_name = ''))")
		return
	}
	sb.WriteString("condition_name = ?)")
	*args = append(*args, l.condition)
}

func writeJoinedChildren(sb *strings.Builder, args *[]any, subp ast.Subproblem, subjectID string, pins columnPins, children []int32, sep string) error {
	if len(children) == 0 {
		return fmt.Errorf("set operator requires at least 1 child")
	}
	sb.WriteByte('(')
	for i, childIdx := range children {
		if i > 0 {
			sb.WriteString(sep)
		}
		if err := writeHavingExpr(sb, args, subp, subjectID, pins, childIdx); err != nil {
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
