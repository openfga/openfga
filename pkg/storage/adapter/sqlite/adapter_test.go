package sqlite_test

import (
	"context"
	"database/sql"
	"testing"

	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/adapter/ast"
	sqliteadapter "github.com/openfga/openfga/pkg/storage/adapter/sqlite"
	"github.com/openfga/openfga/pkg/storage/sqlcommon"
	"github.com/openfga/openfga/pkg/storage/sqlite"
	storagefixtures "github.com/openfga/openfga/pkg/testfixtures/storage"
	"github.com/openfga/openfga/pkg/tuple"
)

const (
	from         = " FROM tuple WHERE store = ? AND object_type = ? AND object_id = ? AND "
	selectOne    = "SELECT 1" + from
	selectCount  = "SELECT COUNT(1)" + from
	selectRows   = "SELECT relation, COALESCE(condition_name, ''), condition_context" + from
	selectRowsID = "SELECT relation, COALESCE(condition_name, ''), condition_context, user_object_id" + from
	noCond       = " AND (condition_name IS NULL OR condition_name = '')"
)

func leaf(rel, subjType, cond string) ast.RewriteNode {
	return ast.RewriteNode{Kind: ast.RewriteComputed, Relation: rel, SubjectType: subjType, Condition: cond}
}

// mixedTree is ((a or b) but not c) and d.
func mixedTree(a, b, c, d ast.RewriteNode) []ast.RewriteNode {
	return []ast.RewriteNode{
		{Kind: ast.RewriteIntersection, Children: []int32{1, 6}},
		{Kind: ast.RewriteExclusion, Children: []int32{2, 5}},
		{Kind: ast.RewriteUnion, Children: []int32{3, 4}},
		a, b, c, d,
	}
}

// wildTree is (a or b) and (d1 or d2).
func wildTree(a, b, d1, d2 ast.RewriteNode) []ast.RewriteNode {
	return []ast.RewriteNode{
		{Kind: ast.RewriteIntersection, Children: []int32{1, 4}},
		{Kind: ast.RewriteUnion, Children: []int32{2, 3}},
		a, b,
		{Kind: ast.RewriteUnion, Children: []int32{5, 6}},
		d1, d2,
	}
}

// recordingDB records each query before running it.
type recordingDB struct {
	sqliteadapter.DBTX
	query string
	args  []any
}

func (d *recordingDB) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	d.query, d.args = query, args
	return d.DBTX.QueryContext(ctx, query, args...)
}

// TestSolve checks each query's SQL and its result against seeded tuples, including noise each
// query must exclude.
func TestSolve(t *testing.T) {
	dsn, err := sqlite.PrepareDSN(storagefixtures.RunDatastoreTestContainer(t, "sqlite").GetConnectionURI(true))
	require.NoError(t, err)
	db, err := sql.Open("sqlite", dsn)
	require.NoError(t, err)
	ds, err := sqlite.NewWithDB(db, sqlcommon.NewConfig())
	require.NoError(t, err)
	t.Cleanup(ds.Close)
	ctx := context.Background()
	store := ulid.Make().String()

	writes := []*openfgav1.TupleKey{
		tuple.NewTupleKey("resource:1", "d_a", "user:alice"),
		tuple.NewTupleKey("resource:1", "d_d", "user:alice"),
		tuple.NewTupleKey("resource:1", "d_c", "user:bob"),
		tuple.NewTupleKey("resource:noise", "d_c", "user:alice"),
		tuple.NewTupleKeyWithCondition("resource:2", "dc_a", "user:alice", "bh", nil),
		tuple.NewTupleKeyWithCondition("resource:2", "dc_d", "user:alice", "dev", nil),
		tuple.NewTupleKeyWithCondition("resource:2", "dc_a", "user:bob", "bh", nil),
		tuple.NewTupleKey("resource:3", "w_a", "user:*"),
		tuple.NewTupleKey("resource:3", "w_d", "user:*"),
		tuple.NewTupleKey("resource:3", "w_b", "user:alice"),
		tuple.NewTupleKeyWithCondition("resource:4", "wc_a", "user:*", "bh", nil),
		tuple.NewTupleKeyWithCondition("resource:4", "wc_d", "user:*", "dev", nil),
		tuple.NewTupleKeyWithCondition("resource:4", "wc_b", "user:alice", "dev", nil),
		tuple.NewTupleKey("resource:5", "viewer", "group:eng#member"),
		tuple.NewTupleKey("resource:5", "viewer", "group:eng"),
		tuple.NewTupleKey("resource:6", "viewer", "user:alice"),
		tuple.NewTupleKeyWithCondition("resource:6", "viewer", "user:*", "dev", nil),
	}
	require.NoError(t, ds.Write(ctx, store, nil, writes))

	tests := []struct {
		name      string
		subjectID string
		objectID  string
		cond      bool
		rewrite   []ast.RewriteNode
		query     string
		args      []any
		allowed   bool
		rows      []adapter.TupleRow
	}{
		{
			name:      "direct_no_wildcard_no_condition",
			subjectID: "alice", objectID: "1",
			rewrite: mixedTree(leaf("d_a", "user", ""), leaf("d_b", "user", ""), leaf("d_c", "user", ""), leaf("d_d", "user", "")),
			query: selectCount + "relation IN (?, ?, ?, ?) AND user_object_type = ? AND user_relation = ? AND user_object_id = ? AND user_type = 'user'" + noCond +
				" HAVING (((COUNT(1) FILTER (WHERE relation = ?) > 0 OR COUNT(1) FILTER (WHERE relation = ?) > 0) AND NOT COUNT(1) FILTER (WHERE relation = ?) > 0) AND COUNT(1) FILTER (WHERE relation = ?) > 0) LIMIT 1",
			args:    []any{store, "resource", "1", "d_a", "d_b", "d_c", "d_d", "user", "", "alice", "d_a", "d_b", "d_c", "d_d"},
			allowed: true,
		},
		{
			name:      "direct_no_wildcard_condition",
			subjectID: "alice", objectID: "2", cond: true,
			rewrite: mixedTree(leaf("dc_a", "user", "bh"), leaf("dc_b", "user", "dev"), leaf("dc_c", "user", "bh"), leaf("dc_d", "user", "dev")),
			query: selectRows + "relation IN (?, ?, ?, ?) AND user_object_type = ? AND user_relation = ? AND user_object_id = ? AND user_type = 'user'" +
				" AND ((relation = ? AND condition_name = ?) OR (relation = ? AND condition_name = ?) OR (relation = ? AND condition_name = ?) OR (relation = ? AND condition_name = ?))",
			args:    []any{store, "resource", "2", "dc_a", "dc_b", "dc_c", "dc_d", "user", "", "alice", "dc_a", "bh", "dc_b", "dev", "dc_c", "bh", "dc_d", "dev"},
			allowed: true,
			rows: []adapter.TupleRow{
				{ObjectID: "alice", Relation: "dc_a", ConditionName: "bh"},
				{ObjectID: "alice", Relation: "dc_d", ConditionName: "dev"},
			},
		},
		{
			// w_a admits only alice and w_b only '*', but the stored tuples are the other way round.
			// w_d admits every queried subject, so its FILTER omits user_object_id.
			name:      "direct_wildcard_no_condition",
			subjectID: "alice", objectID: "3",
			rewrite: wildTree(leaf("w_a", "user", ""), leaf("w_b", "user:*", ""), leaf("w_d", "user", ""), leaf("w_d", "user:*", "")),
			query: selectCount + "relation IN (?, ?, ?) AND user_object_type = ? AND user_relation = ? AND user_object_id IN (?, ?) AND user_type IN ('user', 'userset')" + noCond +
				" HAVING ((COUNT(1) FILTER (WHERE relation = ? AND user_object_id = ?) > 0 OR COUNT(1) FILTER (WHERE relation = ? AND user_object_id = ?) > 0) AND (COUNT(1) FILTER (WHERE relation = ?) > 0)) LIMIT 1",
			args:    []any{store, "resource", "3", "w_a", "w_b", "w_d", "user", "", "alice", "*", "w_a", "alice", "w_b", "*", "w_d"},
			allowed: false,
		},
		{
			name:      "direct_allowed_via_wildcard",
			subjectID: "alice", objectID: "3",
			rewrite: wildTree(leaf("w_a", "user", ""), leaf("w_a", "user:*", ""), leaf("w_d", "user", ""), leaf("w_d", "user:*", "")),
			query: selectCount + "relation IN (?, ?) AND user_object_type = ? AND user_relation = ? AND user_object_id IN (?, ?) AND user_type IN ('user', 'userset')" + noCond +
				" HAVING ((COUNT(1) FILTER (WHERE relation = ?) > 0) AND (COUNT(1) FILTER (WHERE relation = ?) > 0)) LIMIT 1",
			args:    []any{store, "resource", "3", "w_a", "w_d", "user", "", "alice", "*", "w_a", "w_d"},
			allowed: true,
		},
		{
			name:      "pure_union_partial_subjects_keeps_having",
			subjectID: "alice", objectID: "3",
			rewrite: []ast.RewriteNode{
				{Kind: ast.RewriteUnion, Children: []int32{1, 2}},
				leaf("w_b", "user:*", ""), leaf("w_c", "user", ""),
			},
			query: selectCount + "relation IN (?, ?) AND user_object_type = ? AND user_relation = ? AND user_object_id IN (?, ?) AND user_type IN ('user', 'userset')" + noCond +
				" HAVING (COUNT(1) FILTER (WHERE relation = ? AND user_object_id = ?) > 0 OR COUNT(1) FILTER (WHERE relation = ? AND user_object_id = ?) > 0) LIMIT 1",
			args:    []any{store, "resource", "3", "w_b", "w_c", "user", "", "alice", "*", "w_b", "*", "w_c", "alice"},
			allowed: false,
		},
		{
			name:      "pure_union_concrete_and_wildcard_keeps_having",
			subjectID: "alice", objectID: "3",
			rewrite: []ast.RewriteNode{
				{Kind: ast.RewriteUnion, Children: []int32{1, 2}},
				leaf("w_a", "user", ""), leaf("w_a", "user:*", ""),
			},
			query:   selectCount + "relation = ? AND user_object_type = ? AND user_relation = ? AND user_object_id IN (?, ?) AND user_type IN ('user', 'userset')" + noCond + " HAVING (COUNT(1) > 0) LIMIT 1",
			args:    []any{store, "resource", "3", "w_a", "user", "", "alice", "*"},
			allowed: true,
		},
		{
			// wc_a's tuple is '*' but its leaf admits only alice; wc_b's is alice but its leaf admits only '*'.
			name:      "direct_wildcard_condition",
			subjectID: "alice", objectID: "4", cond: true,
			rewrite: wildTree(leaf("wc_a", "user", "bh"), leaf("wc_b", "user:*", "dev"), leaf("wc_d", "user", "dev"), leaf("wc_d", "user:*", "dev")),
			query: selectRowsID + "relation IN (?, ?, ?) AND user_object_type = ? AND user_relation = ? AND user_object_id IN (?, ?) AND user_type IN ('user', 'userset')" +
				" AND ((relation = ? AND user_object_id = ? AND condition_name = ?) OR (relation = ? AND user_object_id = ? AND condition_name = ?)" +
				" OR (relation = ? AND user_object_id = ? AND condition_name = ?) OR (relation = ? AND user_object_id = ? AND condition_name = ?))",
			args:    []any{store, "resource", "4", "wc_a", "wc_b", "wc_d", "user", "", "alice", "*", "wc_a", "alice", "bh", "wc_b", "*", "dev", "wc_d", "alice", "dev", "wc_d", "*", "dev"},
			allowed: true,
			rows:    []adapter.TupleRow{{ObjectID: "*", Relation: "wc_d", ConditionName: "dev"}},
		},
		{
			name:      "wildcard_req_wildcard_no_condition",
			subjectID: "*", objectID: "3",
			rewrite: wildTree(leaf("w_a", "user:*", ""), leaf("w_b", "user:*", ""), leaf("w_d", "user:*", ""), leaf("w_d", "user:*", "")),
			query: selectCount + "relation IN (?, ?, ?) AND user_object_type = ? AND user_relation = ? AND user_object_id = ? AND user_type = 'userset'" + noCond +
				" HAVING ((COUNT(1) FILTER (WHERE relation = ?) > 0 OR COUNT(1) FILTER (WHERE relation = ?) > 0) AND (COUNT(1) FILTER (WHERE relation = ?) > 0)) LIMIT 1",
			args:    []any{store, "resource", "3", "w_a", "w_b", "w_d", "user", "", "*", "w_a", "w_b", "w_d"},
			allowed: true,
		},
		{
			name:      "wildcard_req_wildcard_condition",
			subjectID: "*", objectID: "4", cond: true,
			rewrite: wildTree(leaf("wc_a", "user:*", "bh"), leaf("wc_b", "user:*", "dev"), leaf("wc_d", "user:*", "dev"), leaf("wc_d", "user:*", "bh")),
			query: selectRows + "relation IN (?, ?, ?) AND user_object_type = ? AND user_relation = ? AND user_object_id = ? AND user_type = 'userset'" +
				" AND ((relation = ? AND condition_name = ?) OR (relation = ? AND condition_name = ?) OR (relation = ? AND condition_name IN (?, ?)))",
			args:    []any{store, "resource", "4", "wc_a", "wc_b", "wc_d", "user", "", "*", "wc_a", "bh", "wc_b", "dev", "wc_d", "dev", "bh"},
			allowed: true,
			rows: []adapter.TupleRow{
				{ObjectID: "*", Relation: "wc_a", ConditionName: "bh"},
				{ObjectID: "*", Relation: "wc_d", ConditionName: "dev"},
			},
		},
		{
			name:      "pure_union_single_subject_drops_having",
			subjectID: "alice", objectID: "1",
			rewrite: []ast.RewriteNode{
				{Kind: ast.RewriteUnion, Children: []int32{1, 2}},
				leaf("d_a", "user", ""),
				{Kind: ast.RewriteUnion, Children: []int32{3, 4}},
				leaf("d_b", "user", ""), leaf("d_c", "user", ""),
			},
			query:   selectOne + "relation IN (?, ?, ?) AND user_object_type = ? AND user_relation = ? AND user_object_id = ? AND user_type = 'user'" + noCond + " LIMIT 1",
			args:    []any{store, "resource", "1", "d_a", "d_b", "d_c", "user", "", "alice"},
			allowed: true,
		},
		{
			name:      "userset_subject",
			subjectID: "eng", objectID: "5",
			rewrite: []ast.RewriteNode{{Kind: ast.RewriteThis, SubjectType: "group", SubjectRelation: "member"}},
			query:   selectOne + "relation = ? AND user_object_type = ? AND user_relation = ? AND user_object_id = ? AND user_type = 'userset'" + noCond + " LIMIT 1",
			args:    []any{store, "resource", "5", "viewer", "group", "member", "eng"},
			allowed: true,
		},
		{
			name:      "userset_subject_ignores_other_relation",
			subjectID: "eng", objectID: "5",
			rewrite: []ast.RewriteNode{{Kind: ast.RewriteThis, SubjectType: "group", SubjectRelation: "owner"}},
			query:   selectOne + "relation = ? AND user_object_type = ? AND user_relation = ? AND user_object_id = ? AND user_type = 'userset'" + noCond + " LIMIT 1",
			args:    []any{store, "resource", "5", "viewer", "group", "owner", "eng"},
			allowed: false,
		},
		{
			// The '*' tuple's condition (dev) isn't one its leaf allows.
			name:      "conditioned_mixed_with_unconditioned_keeps_subjects_apart",
			subjectID: "alice", objectID: "6", cond: true,
			rewrite: []ast.RewriteNode{
				{Kind: ast.RewriteUnion, Children: []int32{1, 2, 3}},
				leaf("viewer", "user", "bh"), leaf("viewer", "user", ""), leaf("viewer", "user:*", "bh"),
			},
			query: selectRowsID + "relation = ? AND user_object_type = ? AND user_relation = ? AND user_object_id IN (?, ?) AND user_type IN ('user', 'userset')" +
				" AND ((user_object_id = ? AND (condition_name IS NULL OR condition_name = '' OR condition_name = ?)) OR (user_object_id = ? AND condition_name = ?))",
			args:    []any{store, "resource", "6", "viewer", "user", "", "alice", "*", "alice", "bh", "*", "bh"},
			allowed: true,
			rows:    []adapter.TupleRow{{ObjectID: "alice", Relation: "viewer"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			subp := ast.Subproblem{ObjectType: "resource", ObjectRelation: "viewer", Weight: 1, HasConditions: tt.cond, Rewrite: tt.rewrite}
			rec := &recordingDB{DBTX: db}
			allowed, rows, err := sqliteadapter.NewSolver(rec).Solve(ctx, store, subp, tt.subjectID, tt.objectID)
			require.NoError(t, err)
			require.Equal(t, tt.query, rec.query)
			require.Equal(t, tt.args, rec.args)
			require.Equal(t, tt.allowed, allowed)
			require.ElementsMatch(t, tt.rows, rows)
		})
	}
}

func TestSolveErrors(t *testing.T) {
	a := sqliteadapter.NewSolver(nil)
	subp := ast.Subproblem{ObjectType: "resource", Weight: 2}
	_, _, err := a.Solve(context.Background(), "store", subp, "alice", "1")
	require.ErrorContains(t, err, "unsupported weight: 2")

	subp = ast.Subproblem{ObjectType: "resource", Weight: 1, Rewrite: []ast.RewriteNode{leaf("viewer", "user", "")}}
	_, _, err = a.Solve(context.Background(), "store", subp, "alice", "1", "2")
	require.ErrorContains(t, err, "want 1 object id, got 2")

	subp.Rewrite = []ast.RewriteNode{{Kind: ast.RewriteKind(99)}}
	_, _, err = a.Solve(context.Background(), "store", subp, "alice", "1")
	require.ErrorContains(t, err, "unsupported rewrite kind")
}
