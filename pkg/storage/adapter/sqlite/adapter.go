package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/adapter/ast"
	"github.com/openfga/openfga/pkg/tuple"
)

// DBTX abstracts *sql.DB and *sql.Tx.
type DBTX interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

var _ adapter.Solver = (*Solver)(nil)

// Solver implements adapter.Solver for SQLite.
type Solver struct {
	db DBTX
}

func NewSolver(db DBTX) *Solver {
	return &Solver{db: db}
}

// Solve see [adapter.Solver.Solve].
func (s *Solver) Solve(
	ctx context.Context,
	storeID string,
	subp ast.Subproblem,
	subjectID string,
	objectIDs ...string,
) (bool, []adapter.TupleRow, error) {
	switch subp.Weight {
	case 1:
		if len(objectIDs) != 1 {
			return false, nil, fmt.Errorf("sqlite solver: want 1 object id, got %d", len(objectIDs))
		}
		q, err := newQuery(&subp, subjectID)
		if err != nil {
			return false, nil, err
		}
		if subp.HasConditions {
			return s.w1conditioned(ctx, q, storeID, objectIDs[0])
		}
		allowed, err := s.w1unconditioned(ctx, q, storeID, objectIDs[0])
		return allowed, nil, err
	default:
		return false, nil, fmt.Errorf("sqlite solver: unsupported weight: %d", subp.Weight)
	}
}

// subject is a bitmask of the user_object_id values a leaf matches.
type subject uint8

const (
	concrete           subject = 1 << iota // the request's subject id
	wildcard                               // "*"
	concreteOrWildcard = concrete | wildcard
)

// leaf is one directly assignable type restriction; cond is "" when unconditioned.
// E.g., `viewer: [user:* with c]` is {rel: "viewer", subj: wildcard, cond: "c"}.
type leaf struct {
	rel  string
	subj subject
	cond string
}

// query accumulates one subproblem's SQL and bind args.
type query struct {
	subp *ast.Subproblem

	subjID   string
	subjType string
	subjRel  string

	// queriedSubjects inform which `user_object_id`s to query for in WHERE.
	// E.g., if subjID is a concrete user and a wildcard leaf is encountered, we need to query for both.
	queriedSubjects subject
	rels            []string // distinct leaf relations

	sb   strings.Builder
	args []any
}

// newQuery collects the leaves' combined values (relations, subjects, etc.) for the top-level WHERE.
func newQuery(subp *ast.Subproblem, subjectID string) (*query, error) {
	q := &query{subp: subp, subjID: subjectID}
	leafCount := 0

	for i := range subp.Rewrite {
		n := &subp.Rewrite[i]
		switch n.Kind {
		// Only need to collect for leaves, can skip union/intersection/exclusion, we'll loop to their children
		case ast.RewriteUnion, ast.RewriteIntersection, ast.RewriteExclusion:
		case ast.RewriteThis, ast.RewriteComputed:
			leafCount++
			// All leaves share subjType & subjRel, set them once
			if leafCount == 1 {
				q.subjType = strings.TrimSuffix(n.SubjectType, ":"+tuple.Wildcard)
				q.subjRel = n.SubjectRelation
			}
			l := q.toLeaf(n)
			// Track which subject IDs to query for in the WHERE
			q.queriedSubjects |= l.subj
			// Collect relations for the WHERE
			if !slices.Contains(q.rels, l.rel) {
				q.rels = append(q.rels, l.rel)
			}
		default:
			return nil, fmt.Errorf("sqlite solver: unsupported rewrite kind %d", n.Kind)
		}
	}

	q.sb.Grow(512) // typical queries are 250-470 bytes (based on tests)
	// Up to 6 fixed WHERE args, one per relation, and up to 3 per leaf-filter.
	q.args = make([]any, 0, 6+len(q.rels)+3*leafCount)
	return q, nil
}

// toLeaf returns the relation, subject and condition a This or Computed node matches.
func (q *query) toLeaf(n *ast.RewriteNode) leaf {
	l := leaf{
		rel:  n.Relation,
		subj: concrete,
		cond: n.Condition,
	}
	if n.Kind == ast.RewriteThis {
		l.rel = q.subp.ObjectRelation
	}
	if strings.HasSuffix(n.SubjectType, ":"+tuple.Wildcard) {
		l.subj = wildcard
	}
	return l
}

// userObjectID returns the user_object_id value of a single-value subject.
func (q *query) userObjectID(s subject) string {
	if s == wildcard {
		return tuple.Wildcard
	}
	return q.subjID
}

// w1unconditioned builds the SQL query and returns the allow/deny response for an unconditioned subproblem.
func (s *Solver) w1unconditioned(ctx context.Context, q *query, storeID, objectID string) (bool, error) {
	// We don't need the HAVING clause for a pure union since it's just OR-ing a bunch of relations
	// and `relation IN (...)` cover that. The exception is when we need to specify a subject ID
	// per relation (e.g., some are for wildcard, some are for concrete user). That can only happen
	// when we're querying for both the concrete and wildcard users.
	needsHaving := q.queriedSubjects == concreteOrWildcard || slices.ContainsFunc(q.subp.Rewrite, func(n ast.RewriteNode) bool {
		return n.Kind == ast.RewriteIntersection || n.Kind == ast.RewriteExclusion
	})

	// SQLite only allows HAVING without GROUP BY on an aggregate SELECT.
	if needsHaving {
		q.sb.WriteString("SELECT COUNT(1)")
	} else {
		q.sb.WriteString("SELECT 1")
	}
	q.writeWhere(storeID, objectID)
	q.sb.WriteString(" AND (condition_name IS NULL OR condition_name = '')")
	if needsHaving {
		q.sb.WriteString(" HAVING ")
		q.writeHaving(0)
	}
	q.sb.WriteString(" LIMIT 1")

	rows, err := s.db.QueryContext(ctx, q.sb.String(), q.args...)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	allowed := rows.Next()
	return allowed, rows.Err()
}

// writeHaving writes subp.Rewrite[idx] as a boolean over per-leaf COUNTs.
func (q *query) writeHaving(idx int32) {
	n := &q.subp.Rewrite[idx]
	switch n.Kind {
	case ast.RewriteThis, ast.RewriteComputed:
		q.writeCount(q.toLeaf(n))
	case ast.RewriteUnion:
		q.writeUnion(n.Children)
	case ast.RewriteIntersection:
		q.sb.WriteByte('(')
		for i, c := range n.Children {
			if i > 0 {
				q.sb.WriteString(" AND ")
			}
			q.writeHaving(c)
		}
		q.sb.WriteByte(')')
	case ast.RewriteExclusion:
		q.sb.WriteByte('(')
		q.writeHaving(n.Children[0])
		q.sb.WriteString(" AND NOT ")
		q.writeHaving(n.Children[1])
		q.sb.WriteByte(')')
	}
}

// writeUnion merges leaf children on the same relation into one COUNT over their combined subjects.
func (q *query) writeUnion(children []int32) {
	var buf [8]leaf // keeps typical unions off the heap
	merged := buf[:0]
	q.sb.WriteByte('(')
	n := 0
	for _, c := range children {
		node := &q.subp.Rewrite[c]
		if node.Kind != ast.RewriteThis && node.Kind != ast.RewriteComputed {
			if n > 0 {
				q.sb.WriteString(" OR ")
			}
			q.writeHaving(c)
			n++
			continue
		}
		l := q.toLeaf(node)
		if i := slices.IndexFunc(merged, func(m leaf) bool { return m.rel == l.rel }); i >= 0 {
			merged[i].subj |= l.subj
		} else {
			merged = append(merged, l)
		}
	}
	for _, l := range merged {
		if n > 0 {
			q.sb.WriteString(" OR ")
		}
		q.writeCount(l)
		n++
	}
	q.sb.WriteByte(')')
}

// writeCount writes a COUNT over the rows matching l, omitting columns the pre-filter pins.
func (q *query) writeCount(l leaf) {
	q.sb.WriteString("COUNT(1)")
	filterRel := len(q.rels) > 1
	filterSubj := l.subj != q.queriedSubjects
	if filterRel || filterSubj {
		q.sb.WriteString(" FILTER (WHERE ")
		if filterRel {
			q.writeIn("relation", l.rel)
		}
		if filterRel && filterSubj {
			q.sb.WriteString(" AND ")
		}
		if filterSubj {
			q.writeUserObjectID(l.subj)
		}
		q.sb.WriteByte(')')
	}
	q.sb.WriteString(" > 0")
}

// w1conditioned returns the candidate tuples for in-app CEL evaluation. TupleRow.ObjectID holds the
// tuple's subject id, not an object id.
func (s *Solver) w1conditioned(ctx context.Context, q *query, storeID, objectID string) (bool, []adapter.TupleRow, error) {
	var row adapter.TupleRow
	dest := []any{&row.Relation, &row.ConditionName, &row.ConditionCtx}
	// COALESCE condition_name because a NULL can't be scanned into a string.
	q.sb.WriteString("SELECT relation, COALESCE(condition_name, ''), condition_context")
	if q.queriedSubjects == concreteOrWildcard {
		// Only then can rows differ in user_object_id.
		q.sb.WriteString(", user_object_id")
		dest = append(dest, &row.ObjectID)
	} else {
		row.ObjectID = q.userObjectID(q.queriedSubjects)
	}
	q.writeWhere(storeID, objectID)
	q.sb.WriteString(" AND (")
	for i, f := range q.conditionedFilters() {
		if i > 0 {
			q.sb.WriteString(" OR ")
		}
		q.writeConditionedFilter(f)
	}
	q.sb.WriteByte(')')

	rows, err := s.db.QueryContext(ctx, q.sb.String(), q.args...)
	if err != nil {
		return false, nil, err
	}
	defer rows.Close()
	var out []adapter.TupleRow
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return false, nil, err
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return false, nil, err
	}
	return len(out) > 0, out, nil
}

// conditionedFilter is one OR'd predicate of the conditioned query: a relation, the subjects it
// admits, and the conditions allowed for them.
type conditionedFilter struct {
	rel    string
	subj   subject
	noCond bool     // also admits tuples without a condition
	conds  []string // sorted condition names
}

// conditionedFilters groups leaves into one filter per relation and condition set. A relation's
// concrete and wildcard subjects share a filter only when their condition sets match, so a filter
// never admits a (subject, condition) pair no leaf allows.
func (q *query) conditionedFilters() []conditionedFilter {
	fs := make([]conditionedFilter, 0, 2*len(q.rels)) // at most one concrete and wildcard per relation
	for ni := range q.subp.Rewrite {
		n := &q.subp.Rewrite[ni]
		if n.Kind != ast.RewriteThis && n.Kind != ast.RewriteComputed {
			continue
		}
		l := q.toLeaf(n)
		i := slices.IndexFunc(fs, func(f conditionedFilter) bool { return f.rel == l.rel && f.subj == l.subj })
		if i < 0 {
			fs = append(fs, conditionedFilter{rel: l.rel, subj: l.subj})
			i = len(fs) - 1
		}
		switch {
		case l.cond == "":
			fs[i].noCond = true
		case !slices.Contains(fs[i].conds, l.cond):
			fs[i].conds = append(fs[i].conds, l.cond)
		}
	}

	// Optional, only shortens the SQL: when a relation's concrete and wildcard subjects allow the same
	// conditions, we can merge them into one filter and omit user_object_id from it.
	for i := range fs {
		slices.Sort(fs[i].conds) // so that slices.Equal can compare conditions
	}
	for i := 0; i < len(fs); i++ {
		for j := i + 1; j < len(fs); j++ {
			if fs[j].rel == fs[i].rel && fs[j].noCond == fs[i].noCond && slices.Equal(fs[j].conds, fs[i].conds) {
				fs[i].subj |= fs[j].subj
				fs = slices.Delete(fs, j, j+1)
				break // a relation has at most two filters: concrete and wildcard
			}
		}
	}
	return fs
}

// writeConditionedFilter writes f, omitting columns the pre-filter pins.
func (q *query) writeConditionedFilter(f conditionedFilter) {
	q.sb.WriteByte('(')
	if len(q.rels) > 1 {
		q.writeIn("relation", f.rel)
		q.sb.WriteString(" AND ")
	}
	if f.subj != q.queriedSubjects {
		q.writeUserObjectID(f.subj)
		q.sb.WriteString(" AND ")
	}
	switch {
	case !f.noCond:
		q.writeIn("condition_name", f.conds...)
	case len(f.conds) == 0:
		// An unconditioned tuple may store NULL or ''.
		q.sb.WriteString("(condition_name IS NULL OR condition_name = '')")
	default:
		q.sb.WriteString("(condition_name IS NULL OR condition_name = '' OR ")
		q.writeIn("condition_name", f.conds...)
		q.sb.WriteByte(')')
	}
	q.sb.WriteByte(')')
}

// writeWhere writes the WHERE filters that are shared for all queries, pinning each index column.
func (q *query) writeWhere(storeID, objectID string) {
	q.sb.WriteString(" FROM tuple WHERE store = ? AND object_type = ? AND object_id = ? AND ")
	q.args = append(q.args, storeID, q.subp.ObjectType, objectID)
	q.writeIn("relation", q.rels...)
	q.sb.WriteString(" AND user_object_type = ? AND user_relation = ? AND ")
	q.args = append(q.args, q.subjType, q.subjRel)
	q.writeUserObjectID(q.queriedSubjects)
	// user_type is 'userset' for usersets and wildcards, otherwise 'user'.
	switch {
	case q.subjRel != "" || q.queriedSubjects == wildcard:
		q.sb.WriteString(" AND user_type = 'userset'")
	case q.queriedSubjects == concrete:
		q.sb.WriteString(" AND user_type = 'user'")
	default:
		q.sb.WriteString(" AND user_type IN ('user', 'userset')")
	}
}

// writeUserObjectID writes the user_object_id predicate matching s.
func (q *query) writeUserObjectID(s subject) {
	if s == concreteOrWildcard {
		q.sb.WriteString("user_object_id IN (?, ?)")
		q.args = append(q.args, q.subjID, tuple.Wildcard)
		return
	}
	q.sb.WriteString("user_object_id = ?")
	q.args = append(q.args, q.userObjectID(s))
}

// writeIn writes `col = ?` or `col IN (?, ...)` and binds vals.
func (q *query) writeIn(col string, vals ...string) {
	q.sb.WriteString(col)
	if len(vals) == 1 {
		q.sb.WriteString(" = ?")
	} else {
		q.sb.WriteString(" IN (?")
		for range len(vals) - 1 {
			q.sb.WriteString(", ?")
		}
		q.sb.WriteByte(')')
	}
	for _, v := range vals {
		q.args = append(q.args, v)
	}
}
