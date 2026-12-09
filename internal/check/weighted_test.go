package check

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"
	"github.com/openfga/language/pkg/go/graph"

	"github.com/openfga/openfga/internal/modelgraph"
	"github.com/openfga/openfga/internal/planner"
	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/adapter/ast"
	"github.com/openfga/openfga/pkg/storage/cache/keys"
	"github.com/openfga/openfga/pkg/storage/sqlcommon"
	sqlitestorage "github.com/openfga/openfga/pkg/storage/sqlite"
	storagefixtures "github.com/openfga/openfga/pkg/testfixtures/storage"
	"github.com/openfga/openfga/pkg/testutils"
	"github.com/openfga/openfga/pkg/tuple"
)

// --- unit tests: weight1 against a fakeSolver -----------------------------

// entryEdges returns the flattened weight-1 edges out of the entry object#relation node, as
// ResolveUnion would forward them to the group strategy.
func entryEdges(t *testing.T, g *modelgraph.AuthorizationModelGraph, req *Request, object, relation string) []*graph.WeightedAuthorizationModelEdge {
	t.Helper()
	node, ok := g.GetNodeByID(tuple.ToObjectRelationString(tuple.GetType(object), relation))
	require.True(t, ok)
	e, err := g.FlattenNode(node, req.GetUserType(), req.IsTypedWildcard(), "")
	require.NoError(t, err)
	return e
}

// fakeSolver captures the Subproblem weight1 builds and returns canned results, so unit tests can
// assert the engine's translation and logic without a datastore.
type fakeSolver struct {
	calls     int
	gotSub    ast.Subproblem
	gotSubID  string
	gotObjIDs []string

	allowed bool
	rows    []adapter.TupleRow
	err     error
}

func (f *fakeSolver) Solve(_ context.Context, _ string, sub ast.Subproblem, subjectID string, objectIDs ...string) (bool, []adapter.TupleRow, error) {
	f.calls++
	f.gotSub, f.gotSubID, f.gotObjIDs = sub, subjectID, objectIDs
	return f.allowed, f.rows, f.err
}

// runWeight1 resolves document:1#viewer@user:alice against r, forwarding the entry node's weight-1
// edges as a union (the common entry shape).
func runWeight1(t *testing.T, g *modelgraph.AuthorizationModelGraph, r adapter.Solver, ctxTuples ...*openfgav1.TupleKey) (bool, error) {
	t.Helper()
	const object, relation, user = "document:1", "viewer", "user:alice"
	req, err := NewRequest(RequestParams{
		StoreID:          "store1",
		Model:            g,
		TupleKey:         tuple.NewTupleKey(object, relation, user),
		ContextualTuples: ctxTuples,
	})
	require.NoError(t, err)
	res, err := NewWeighted(g, nil).weight1(context.Background(), req, r, entryEdges(t, g, req, object, relation), graph.UnionOperator)
	if err != nil {
		return false, err
	}
	return res.GetAllowed(), nil
}

// directNodes returns the This/Computed leaves of a Subproblem.
func directNodes(sub ast.Subproblem) []ast.RewriteNode {
	var out []ast.RewriteNode
	for _, n := range sub.Rewrite {
		if n.Kind == ast.RewriteThis || n.Kind == ast.RewriteComputed {
			out = append(out, n)
		}
	}
	return out
}

func TestWeightedWeight1_UnconditionedReturnsSolverResult(t *testing.T) {
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define viewer: [user]`)

	t.Run("granted", func(t *testing.T) {
		f := &fakeSolver{allowed: true}
		allowed, err := runWeight1(t, g, f)
		require.NoError(t, err)
		require.True(t, allowed)
		require.Equal(t, 1, f.calls)
		require.Equal(t, "alice", f.gotSubID)
		require.Equal(t, []string{"1"}, f.gotObjIDs)
	})
	t.Run("denied", func(t *testing.T) {
		f := &fakeSolver{allowed: false}
		allowed, err := runWeight1(t, g, f)
		require.NoError(t, err)
		require.False(t, allowed)
	})
}

// TestWeightedWeight1_ContextualShortCircuitSkipsSolve pins that a contextual tuple deciding the check
// short-circuits before any solver round-trip.
func TestWeightedWeight1_ContextualShortCircuitSkipsSolve(t *testing.T) {
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define viewer: [user]`)

	f := &fakeSolver{}
	ct := tuple.NewTupleKey("document:1", "viewer", "user:alice")
	allowed, err := runWeight1(t, g, f, ct)
	require.NoError(t, err)
	require.True(t, allowed)
	require.Zero(t, f.calls, "solver must not be called when a contextual tuple decides the check")
}

// TestWeightedWeight1_SubproblemWildcardEncoding pins that [user, user:*] forwards sibling leaves whose
// SubjectType encodes the wildcard.
func TestWeightedWeight1_SubproblemWildcardEncoding(t *testing.T) {
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define viewer: [user, user:*]`)

	f := &fakeSolver{allowed: true}
	_, err := runWeight1(t, g, f)
	require.NoError(t, err)
	require.Equal(t, 1, f.calls)

	subjTypes := make([]string, 0, 2)
	for _, n := range directNodes(f.gotSub) {
		require.Equal(t, "viewer", n.Relation)
		subjTypes = append(subjTypes, n.SubjectType)
	}
	require.ElementsMatch(t, []string{"user", "user:*"}, subjTypes)
}

// TestWeightedWeight1_SubproblemConditionPerLeaf pins that a conditioned assignment forwards the
// condition name on its leaf and selects the conditioned (row-gathering) path.
func TestWeightedWeight1_SubproblemConditionPerLeaf(t *testing.T) {
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define viewer: [user with cond]
		condition cond(x: int) { x > 0 }`)

	f := &fakeSolver{} // no rows -> conditioned re-walk finds nothing -> denied
	allowed, err := runWeight1(t, g, f)
	require.NoError(t, err)
	require.False(t, allowed)
	require.Equal(t, 1, f.calls)

	leaves := directNodes(f.gotSub)
	require.Len(t, leaves, 1)
	require.Equal(t, "cond", leaves[0].Condition)
}

// TestWeightedWeight1_SolverErrorPropagates pins that a solver error surfaces unchanged.
func TestWeightedWeight1_SolverErrorPropagates(t *testing.T) {
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define viewer: [user]`)

	boom := errors.New("boom")
	f := &fakeSolver{err: boom}
	_, err := runWeight1(t, g, f)
	require.ErrorIs(t, err, boom)
}

// TestFlattenInternsIdenticalNodes pins that structurally identical nodes collapse to one slot: the
// arena is a DAG, the root is at index 0, and every child's index exceeds its parents'.
func TestFlattenInternsIdenticalNodes(t *testing.T) {
	rel3 := &rwNode{kind: ast.RewriteComputed, relation: "rel3", subjType: "user"}
	// (rel3 OR rel5) BUT NOT (rel3 ... ) — rel3 appears in two branches as an identical node.
	root := &rwNode{kind: ast.RewriteExclusion, children: []*rwNode{
		{kind: ast.RewriteUnion, children: []*rwNode{
			rel3,
			{kind: ast.RewriteComputed, relation: "rel5", subjType: "user"},
		}},
		{kind: ast.RewriteExclusion, children: []*rwNode{
			{kind: ast.RewriteComputed, relation: "rel3", subjType: "user"}, // distinct pointer, same shape
			{kind: ast.RewriteComputed, relation: "rel4", subjType: "user"},
		}},
	}}

	arena := flatten(root)

	// rel3 is interned once even though it is referenced from two branches.
	rel3Count := 0
	for _, n := range arena {
		if n.Kind == ast.RewriteComputed && n.Relation == "rel3" {
			rel3Count++
		}
	}
	require.Equal(t, 1, rel3Count, "identical rel3 leaves must share a single slot")

	require.Equal(t, ast.RewriteExclusion, arena[0].Kind, "root must be at index 0")

	// Collect the single rel3 index and confirm two distinct parents reference it.
	var rel3Idx int32 = -1
	for i, n := range arena {
		if n.Kind == ast.RewriteComputed && n.Relation == "rel3" {
			rel3Idx = int32(i)
		}
	}
	parents := 0
	for i := range arena {
		for _, c := range arena[i].Children {
			require.Greater(t, c, int32(i), "every child index must exceed its parent's")
			if c == rel3Idx {
				parents++
			}
		}
	}
	require.Equal(t, 2, parents, "the shared rel3 slot must have two parents")
}

type sqliteEnv struct {
	ds *sqlitestorage.Datastore
}

func setupSQLiteEnv(t *testing.T) *sqliteEnv {
	t.Helper()

	testDatastore := storagefixtures.RunDatastoreTestContainer(t, "sqlite")
	ds, err := sqlitestorage.New(testDatastore.GetConnectionURI(true), sqlcommon.NewConfig())
	require.NoError(t, err)
	t.Cleanup(ds.Close)

	return &sqliteEnv{ds: ds}
}

// run seeds tuples under a fresh store id (so cases never collide), evaluates weight1 for
// object#relation@user, and returns the decision. When set, reqCtx feeds CEL on the conditioned
// path.
func (e *sqliteEnv) run(t *testing.T, g *modelgraph.AuthorizationModelGraph, tuples []*openfgav1.TupleKey, object, relation, user string, reqCtx map[string]any, ctxTuples ...*openfgav1.TupleKey) bool {
	t.Helper()
	ctx := context.Background()
	store := ulid.Make().String()

	if len(tuples) > 0 {
		require.NoError(t, e.ds.Write(ctx, store, nil, tuples))
	}

	params := RequestParams{
		StoreID:          store,
		Model:            g,
		TupleKey:         tuple.NewTupleKey(object, relation, user),
		ContextualTuples: ctxTuples,
	}
	if reqCtx != nil {
		params.Context = testutils.MustNewStruct(t, reqCtx)
	}
	req, err := NewRequest(params)
	require.NoError(t, err)

	s := NewWeighted(g, e.ds)
	edges := entryEdges(t, g, req, object, relation)
	res, err := s.weight1(ctx, req, e.ds.Solver(req.GetConsistency()), edges, graph.UnionOperator)
	require.NoError(t, err)
	return res.GetAllowed()
}

func mustGraph(t *testing.T, model string) *modelgraph.AuthorizationModelGraph {
	t.Helper()
	g, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(model))
	require.NoError(t, err)
	return g
}

// --- unconditioned path ----------------------------------------------------

func TestWeightedWeight1Integration_Direct(t *testing.T) {
	e := setupSQLiteEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define viewer: [user]`)

	t.Run("granted", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "user:alice")}
		require.True(t, e.run(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("denied_no_tuple", func(t *testing.T) {
		require.False(t, e.run(t, g, nil, "document:2", "viewer", "user:alice", nil))
	})
	t.Run("denied_other_user", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "user:bob")}
		require.False(t, e.run(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("denied_other_object", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:2", "viewer", "user:alice")}
		require.False(t, e.run(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
}

func TestWeightedWeight1Integration_Union(t *testing.T) {
	e := setupSQLiteEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define editor: [user]
				define viewer: [user] or editor`)

	t.Run("via_direct", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "user:alice")}
		require.True(t, e.run(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("via_editor", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "editor", "user:alice")}
		require.True(t, e.run(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("denied", func(t *testing.T) {
		require.False(t, e.run(t, g, nil, "document:1", "viewer", "user:alice", nil))
	})
}

// TestWeightedWeight1Integration_UnionOfIntersections pins that each intersection under a union still
// needs all of its relations, so one relation from each arm does not grant.
func TestWeightedWeight1Integration_UnionOfIntersections(t *testing.T) {
	e := setupSQLiteEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define a: [user]
				define b: [user]
				define c: [user]
				define d: [user]
				define viewer: (a and b) or (c and d)`)

	tk := func(rel string) *openfgav1.TupleKey { return tuple.NewTupleKey("document:1", rel, "user:alice") }
	tests := []struct {
		name    string
		tuples  []*openfgav1.TupleKey
		allowed bool
	}{
		{name: "granted_first_arm", tuples: []*openfgav1.TupleKey{tk("a"), tk("b")}, allowed: true},
		{name: "granted_second_arm", tuples: []*openfgav1.TupleKey{tk("c"), tk("d")}, allowed: true},
		{name: "denied_one_from_each_arm", tuples: []*openfgav1.TupleKey{tk("a"), tk("d")}, allowed: false},
		{name: "denied_single_relation", tuples: []*openfgav1.TupleKey{tk("b")}, allowed: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.allowed, e.run(t, g, tc.tuples, "document:1", "viewer", "user:alice", nil))
		})
	}
}

func TestWeightedWeight1Integration_Intersection(t *testing.T) {
	e := setupSQLiteEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define editor: [user]
				define viewer: [user] and editor`)

	t.Run("both", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{
			tuple.NewTupleKey("document:1", "viewer", "user:alice"),
			tuple.NewTupleKey("document:1", "editor", "user:alice"),
		}
		require.True(t, e.run(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("only_viewer", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "user:alice")}
		require.False(t, e.run(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("only_editor", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "editor", "user:alice")}
		require.False(t, e.run(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
}

func TestWeightedWeight1Integration_Exclusion(t *testing.T) {
	e := setupSQLiteEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define banned: [user]
				define viewer: [user] but not banned`)

	t.Run("granted_not_banned", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "user:alice")}
		require.True(t, e.run(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("denied_banned", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{
			tuple.NewTupleKey("document:1", "viewer", "user:alice"),
			tuple.NewTupleKey("document:1", "banned", "user:alice"),
		}
		require.False(t, e.run(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("denied_no_base", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "banned", "user:alice")}
		require.False(t, e.run(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
}

func TestWeightedWeight1Integration_Wildcard(t *testing.T) {
	e := setupSQLiteEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define viewer: [user, user:*]`)

	t.Run("granted_via_wildcard", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "user:*")}
		require.True(t, e.run(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("granted_via_direct", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "user:alice")}
		require.True(t, e.run(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("denied", func(t *testing.T) {
		require.False(t, e.run(t, g, nil, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("granted_wildcard_request", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "user:*")}
		require.True(t, e.run(t, g, tuples, "document:1", "viewer", "user:*", nil))
	})
	t.Run("denied_wildcard_request_direct_tuple", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "user:alice")}
		require.False(t, e.run(t, g, tuples, "document:1", "viewer", "user:*", nil))
	})
}

// TestWeightedWeight1Integration_UsersetSubject pins that a userset request subject, whose direct edge
// is weight-1 for its own user type, reads its stored tuple, whose user_type is 'userset'.
func TestWeightedWeight1Integration_UsersetSubject(t *testing.T) {
	e := setupSQLiteEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type group
			relations
				define member: [user]
		type document
			relations
				define viewer: [group#member]`)

	t.Run("granted", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "group:eng#member")}
		require.True(t, e.run(t, g, tuples, "document:1", "viewer", "group:eng#member", nil))
	})
	t.Run("denied", func(t *testing.T) {
		require.False(t, e.run(t, g, nil, "document:1", "viewer", "group:eng#member", nil))
	})
}

// TestWeightedWeight1Integration_NestedTree pins that the single unconditioned query's HAVING tree
// evaluates a deeply nested boolean model correctly.
func TestWeightedWeight1Integration_NestedTree(t *testing.T) {
	e := setupSQLiteEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type employee
		type document
			relations
				define rel1: [user]
				define rel2: [user]
				define rel3: [user]
				define rel4: [user]
				define rel5: [user]
				define rel6: rel7 and rel8
				define rel7: [user]
				define rel8: [user]
				define rel9: [user]
				define rel10: [employee]
				define complex: [user, employee] or (rel1 and (rel2 or (rel3 but not (rel4 or (rel5 and (rel6 but not rel9)))))) or rel10`)

	rels := func(names ...string) []*openfgav1.TupleKey {
		out := make([]*openfgav1.TupleKey, len(names))
		for i, n := range names {
			out[i] = tuple.NewTupleKey("document:2", n, "user:alice")
		}
		return out
	}

	t.Run("direct_viewer_grants", func(t *testing.T) {
		require.True(t, e.run(t, g, rels("complex"), "document:2", "complex", "user:alice", nil))
	})
	t.Run("rel1_and_rel2_grants", func(t *testing.T) {
		require.True(t, e.run(t, g, rels("rel1", "rel2"), "document:2", "complex", "user:alice", nil))
	})
	t.Run("rel1_alone_denies", func(t *testing.T) {
		require.False(t, e.run(t, g, rels("rel1"), "document:2", "complex", "user:alice", nil))
	})
	t.Run("rel1_rel3_grants_via_but_not", func(t *testing.T) {
		// rel1 and (rel2:false or (rel3 but not (rel4:false or ...))) => rel1 and rel3 => granted.
		require.True(t, e.run(t, g, rels("rel1", "rel3"), "document:2", "complex", "user:alice", nil))
	})
	t.Run("rel1_rel3_rel4_denies", func(t *testing.T) {
		// the rel4 branch of the exclusion fires, so (rel3 but not (rel4 or ...)) is false.
		require.False(t, e.run(t, g, rels("rel1", "rel3", "rel4"), "document:2", "complex", "user:alice", nil))
	})
	t.Run("rel1_rel3_rel5_rel7_rel8_denies", func(t *testing.T) {
		// rel5 and (rel6=rel7 and rel8) but not rel9 => the inner subtract is true, so the rel4-or
		// branch is true, so (rel3 but not ...) is false.
		require.False(t, e.run(t, g, rels("rel1", "rel3", "rel5", "rel7", "rel8"), "document:2", "complex", "user:alice", nil))
	})
	t.Run("rel1_rel3_rel5_rel7_rel8_rel9_grants", func(t *testing.T) {
		// rel9 present flips (rel6 but not rel9) to false, so rel5-and is false, so the exclusion's
		// subtract collapses and (rel3 but not ...) is true again.
		require.True(t, e.run(t, g, rels("rel1", "rel3", "rel5", "rel7", "rel8", "rel9"), "document:2", "complex", "user:alice", nil))
	})
	t.Run("rel10_grants_for_employee", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:2", "rel10", "employee:e1")}
		require.True(t, e.run(t, g, tuples, "document:2", "complex", "employee:e1", nil))
	})
}

// --- conditioned path ------------------------------------------------------

func TestWeightedWeight1Integration_Conditioned(t *testing.T) {
	e := setupSQLiteEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define viewer: [user with cond]
		condition cond(x: int) { x > 0 }`)

	condTuple := tuple.NewTupleKeyWithCondition("document:1", "viewer", "user:alice", "cond", nil)

	t.Run("cel_passes", func(t *testing.T) {
		require.True(t, e.run(t, g, []*openfgav1.TupleKey{condTuple}, "document:1", "viewer", "user:alice", map[string]any{"x": 1}))
	})
	t.Run("cel_fails", func(t *testing.T) {
		require.False(t, e.run(t, g, []*openfgav1.TupleKey{condTuple}, "document:1", "viewer", "user:alice", map[string]any{"x": 0}))
	})
	t.Run("no_tuple", func(t *testing.T) {
		require.False(t, e.run(t, g, nil, "document:1", "viewer", "user:alice", map[string]any{"x": 1}))
	})
}

// TestWeightedWeight1Integration_ConditionedExclusion drives the conditioned path through an exclusion
// with a conditioned base and an unconditioned subtract.
func TestWeightedWeight1Integration_ConditionedExclusion(t *testing.T) {
	e := setupSQLiteEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define banned: [user]
				define viewer: [user with cond] but not banned
		condition cond(x: int) { x > 0 }`)

	condTuple := tuple.NewTupleKeyWithCondition("document:1", "viewer", "user:alice", "cond", nil)

	t.Run("granted_when_not_banned", func(t *testing.T) {
		require.True(t, e.run(t, g, []*openfgav1.TupleKey{condTuple}, "document:1", "viewer", "user:alice", map[string]any{"x": 1}))
	})
	t.Run("denied_when_banned", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{condTuple, tuple.NewTupleKey("document:1", "banned", "user:alice")}
		require.False(t, e.run(t, g, tuples, "document:1", "viewer", "user:alice", map[string]any{"x": 1}))
	})
	t.Run("denied_when_condition_fails", func(t *testing.T) {
		require.False(t, e.run(t, g, []*openfgav1.TupleKey{condTuple}, "document:1", "viewer", "user:alice", map[string]any{"x": 0}))
	})
}

// TestWeightedWeight1Integration_StaleConditionOnPlainRelation pins that a conditioned tuple stored
// (directly, bypassing model validation) against a plain [user] relation does not satisfy the
// unconditioned plan, whose count atoms match only unconditioned rows.
func TestWeightedWeight1Integration_StaleConditionOnPlainRelation(t *testing.T) {
	e := setupSQLiteEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define viewer: [user]
		condition cond(x: int) { x > 0 }`)

	stale := tuple.NewTupleKeyWithCondition("document:1", "viewer", "user:alice", "cond", nil)
	require.False(t, e.run(t, g, []*openfgav1.TupleKey{stale}, "document:1", "viewer", "user:alice", nil))
}

// TestWeightedWeight1Integration_StaleWildcardOnDirectLeaf pins that a wildcard tuple stored (directly,
// bypassing model validation) against a relation the model types as plain [user] does not satisfy
// that relation's direct leaf, even though another leaf's wildcard widens the shared WHERE to '*'.
func TestWeightedWeight1Integration_StaleWildcardOnDirectLeaf(t *testing.T) {
	e := setupSQLiteEnv(t)
	tests := []struct {
		name, viewer string
		reqCtx       map[string]any
	}{
		{name: "unconditioned", viewer: "[user]"},
		{name: "conditioned", viewer: "[user with cond]", reqCtx: map[string]any{"x": 1}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			g := mustGraph(t, `
				model
					schema 1.1
				type user
				type document
					relations
						define viewer: `+tc.viewer+`
						define editor: [user:*]
						define can_view: viewer and editor
						define can_view_any: viewer or editor
				condition cond(x: int) { x > 0 }`)

			editor := tuple.NewTupleKey("document:1", "editor", "user:*")
			t.Run("denied_stale_wildcard", func(t *testing.T) {
				stale := tuple.NewTupleKey("document:1", "viewer", "user:*")
				require.False(t, e.run(t, g, []*openfgav1.TupleKey{stale, editor}, "document:1", "can_view", "user:alice", tc.reqCtx))
			})
			t.Run("denied_stale_wildcard_union", func(t *testing.T) {
				// The unconditioned union is answered without HAVING, so the WHERE must pin the subject.
				stale := tuple.NewTupleKey("document:1", "viewer", "user:*")
				require.False(t, e.run(t, g, []*openfgav1.TupleKey{stale}, "document:1", "can_view_any", "user:alice", tc.reqCtx))
			})
			t.Run("granted_wildcard_union", func(t *testing.T) {
				require.True(t, e.run(t, g, []*openfgav1.TupleKey{editor}, "document:1", "can_view_any", "user:alice", tc.reqCtx))
			})
			t.Run("granted_direct", func(t *testing.T) {
				direct := tuple.NewTupleKey("document:1", "viewer", "user:alice")
				if tc.reqCtx != nil {
					direct = tuple.NewTupleKeyWithCondition("document:1", "viewer", "user:alice", "cond", nil)
				}
				require.True(t, e.run(t, g, []*openfgav1.TupleKey{direct, editor}, "document:1", "can_view", "user:alice", tc.reqCtx))
			})
		})
	}
}

// TestWeightedWeight1Integration_ConditionedFiltersUnknownCondition pins that the conditioned filter
// excludes a tuple carrying a condition the edge does not admit, while a tuple with the admitted
// condition still grants (so the filter does not over-narrow).
func TestWeightedWeight1Integration_ConditionedFiltersUnknownCondition(t *testing.T) {
	e := setupSQLiteEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define viewer: [user with cond]
		condition cond(x: int) { x > 0 }
		condition other(x: int) { x > 0 }`)

	t.Run("denied_for_unadmitted_condition", func(t *testing.T) {
		wrong := tuple.NewTupleKeyWithCondition("document:1", "viewer", "user:alice", "other", nil)
		require.False(t, e.run(t, g, []*openfgav1.TupleKey{wrong}, "document:1", "viewer", "user:alice", map[string]any{"x": 1}))
	})
	t.Run("granted_for_admitted_condition", func(t *testing.T) {
		right := tuple.NewTupleKeyWithCondition("document:1", "viewer", "user:alice", "cond", nil)
		require.True(t, e.run(t, g, []*openfgav1.TupleKey{right}, "document:1", "viewer", "user:alice", map[string]any{"x": 1}))
	})
}

// TestWeightedWeight1Integration_ConditionedPairsConditionsPerRelation pins per-relation condition
// pairing: a rel1 tuple carrying rel2's condB and an unconditioned rel2 tuple are each excluded,
// while correctly-paired tuples grant.
func TestWeightedWeight1Integration_ConditionedPairsConditionsPerRelation(t *testing.T) {
	e := setupSQLiteEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define rel1: [user, user with condA]
				define rel2: [user with condB]
				define viewer: rel1 or rel2
		condition condA(x: int) { x > 0 }
		condition condB(x: int) { x > 0 }`)

	t.Run("denied_rel1_with_rel2s_condition", func(t *testing.T) {
		wrong := tuple.NewTupleKeyWithCondition("document:1", "rel1", "user:alice", "condB", nil)
		require.False(t, e.run(t, g, []*openfgav1.TupleKey{wrong}, "document:1", "viewer", "user:alice", map[string]any{"x": 1}))
	})
	t.Run("denied_rel2_unconditioned", func(t *testing.T) {
		wrong := tuple.NewTupleKey("document:1", "rel2", "user:alice")
		require.False(t, e.run(t, g, []*openfgav1.TupleKey{wrong}, "document:1", "viewer", "user:alice", map[string]any{"x": 1}))
	})
	t.Run("granted_rel1_with_condA", func(t *testing.T) {
		right := tuple.NewTupleKeyWithCondition("document:1", "rel1", "user:alice", "condA", nil)
		require.True(t, e.run(t, g, []*openfgav1.TupleKey{right}, "document:1", "viewer", "user:alice", map[string]any{"x": 1}))
	})
	t.Run("granted_rel1_unconditioned", func(t *testing.T) {
		right := tuple.NewTupleKey("document:1", "rel1", "user:alice")
		require.True(t, e.run(t, g, []*openfgav1.TupleKey{right}, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("granted_rel2_with_condB", func(t *testing.T) {
		right := tuple.NewTupleKeyWithCondition("document:1", "rel2", "user:alice", "condB", nil)
		require.True(t, e.run(t, g, []*openfgav1.TupleKey{right}, "document:1", "viewer", "user:alice", map[string]any{"x": 1}))
	})
}

// --- contextual-tuple short-circuit ----------------------------------------

func TestWeightedWeight1Integration_ContextualShortCircuit(t *testing.T) {
	e := setupSQLiteEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define editor: [user]
				define viewer: [user] or editor`)

	// A contextual tuple satisfies the union with no stored tuples at all.
	ct := tuple.NewTupleKey("document:1", "viewer", "user:alice")
	require.True(t, e.run(t, g, nil, "document:1", "viewer", "user:alice", nil, ct))
}

// TestWeightedWeight1Integration_ContextualExclusionBase pins that a contextual tuple deciding an
// exclusion's base still grants when the subtract needs a read and no stored tuple matches it.
func TestWeightedWeight1Integration_ContextualExclusionBase(t *testing.T) {
	e := setupSQLiteEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type document
			relations
				define banned: [user]
				define viewer: [user] but not banned`)

	ct := tuple.NewTupleKey("document:1", "viewer", "user:alice")

	t.Run("granted_contextual_base_only", func(t *testing.T) {
		require.True(t, e.run(t, g, nil, "document:1", "viewer", "user:alice", nil, ct))
	})
	t.Run("granted_contextual_base_also_stored", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "user:alice")}
		require.True(t, e.run(t, g, tuples, "document:1", "viewer", "user:alice", nil, ct))
	})
	t.Run("denied_stored_subtract", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "banned", "user:alice")}
		require.False(t, e.run(t, g, tuples, "document:1", "viewer", "user:alice", nil, ct))
	})
}

// =============================================================================
// Resolver integration tests: ResolveCheck against a real sqlite datastore with WeightedStrategy
// forced for every GroupEdge, cross-checked against DefaultStrategy. These verify that the
// GroupEdges built by GatherLogicalEdges reach weight1 intact when mixed with weight-2+ edges
// or nested under intersections and exclusions.
// =============================================================================

// forceWeightedPlanner selects WeightedPlan whenever it is a candidate and otherwise delegates, so edge
// strategies keep their usual selection.
type forceWeightedPlanner struct {
	planner.Manager
	weightedSelections atomic.Int64
}

func (p *forceWeightedPlanner) GetPlanSelector(key keys.Key) planner.Selector {
	return &forceWeightedSelector{Selector: p.Manager.GetPlanSelector(key), p: p}
}

type forceWeightedSelector struct {
	planner.Selector
	p *forceWeightedPlanner
}

func (s *forceWeightedSelector) Select(candidates map[string]*planner.PlanConfig) *planner.PlanConfig {
	if plan, ok := candidates[WeightedStrategyName]; ok {
		s.p.weightedSelections.Add(1)
		return plan
	}
	return s.Selector.Select(candidates)
}

type resolveEnv struct {
	*sqliteEnv
	base   *planner.Planner
	forced *forceWeightedPlanner
}

// setupResolveEnv fails the test at cleanup if WeightedStrategy was never selected. The check is
// per test rather than per resolve because a union may short-circuit before its GroupEdge is
// dispatched; denied cases always evaluate it.
func setupResolveEnv(t *testing.T) *resolveEnv {
	t.Helper()
	base := planner.New(&planner.Config{})
	e := &resolveEnv{sqliteEnv: setupSQLiteEnv(t), base: base, forced: &forceWeightedPlanner{Manager: base}}
	t.Cleanup(func() {
		base.Stop()
		require.Positive(t, e.forced.weightedSelections.Load(), "WeightedStrategy was never selected")
	})
	return e
}

// resolve seeds tuples under a fresh store id and runs ResolveCheck for object#relation@user
// with WeightedStrategy forced and with weighted optimizations off, requires the two to agree, and
// returns the decision.
func (e *resolveEnv) resolve(t *testing.T, g *modelgraph.AuthorizationModelGraph, tuples []*openfgav1.TupleKey, object, relation, user string, reqCtx map[string]any, ctxTuples ...*openfgav1.TupleKey) bool {
	t.Helper()
	allowed, err := e.tryResolve(t, g, tuples, object, relation, user, reqCtx, ctxTuples...)
	require.NoError(t, err)
	return allowed
}

// tryResolve is resolve without requiring success; the two must also agree on the error.
func (e *resolveEnv) tryResolve(t *testing.T, g *modelgraph.AuthorizationModelGraph, tuples []*openfgav1.TupleKey, object, relation, user string, reqCtx map[string]any, ctxTuples ...*openfgav1.TupleKey) (bool, error) {
	t.Helper()
	ctx := context.Background()
	store := ulid.Make().String()

	if len(tuples) > 0 {
		require.NoError(t, e.ds.Write(ctx, store, nil, tuples))
	}

	resolveWith := func(p planner.Manager, weightedEnabled bool) (bool, error) {
		params := RequestParams{
			StoreID:          store,
			Model:            g,
			TupleKey:         tuple.NewTupleKey(object, relation, user),
			ContextualTuples: ctxTuples,
		}
		if reqCtx != nil {
			params.Context = testutils.MustNewStruct(t, reqCtx)
		}
		req, err := NewRequest(params)
		require.NoError(t, err)

		res, err := New(Config{
			Model:                        g,
			Datastore:                    e.ds,
			Planner:                      p,
			ConcurrencyLimit:             10,
			WeightedOptimizationsEnabled: weightedEnabled,
		}).ResolveCheck(ctx, req)
		return res.GetAllowed(), err
	}

	allowed, err := resolveWith(e.forced, true)
	baseAllowed, baseErr := resolveWith(e.base, false)
	require.Equal(t, baseErr, err, "WeightedStrategy disagrees with DefaultStrategy")
	require.Equal(t, baseAllowed, allowed, "WeightedStrategy disagrees with DefaultStrategy")
	return allowed, err
}

func TestWeightedResolverIntegration_UnionGroupWithTTU(t *testing.T) {
	e := setupResolveEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type folder
			relations
				define viewer: [user]
		type document
			relations
				define parent: [folder]
				define editor: [user]
				define viewer: [user] or editor or viewer from parent`)

	parent := tuple.NewTupleKey("document:1", "parent", "folder:1")

	t.Run("granted_via_direct", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{parent, tuple.NewTupleKey("document:1", "viewer", "user:alice")}
		require.True(t, e.resolve(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("granted_via_editor", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{parent, tuple.NewTupleKey("document:1", "editor", "user:alice")}
		require.True(t, e.resolve(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("granted_via_parent", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{parent, tuple.NewTupleKey("folder:1", "viewer", "user:alice")}
		require.True(t, e.resolve(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("granted_via_contextual_editor", func(t *testing.T) {
		ct := tuple.NewTupleKey("document:1", "editor", "user:alice")
		require.True(t, e.resolve(t, g, []*openfgav1.TupleKey{parent}, "document:1", "viewer", "user:alice", nil, ct))
	})
	t.Run("denied", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{parent, tuple.NewTupleKey("document:1", "editor", "user:bob")}
		require.False(t, e.resolve(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("denied_other_object", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{parent, tuple.NewTupleKey("document:1", "editor", "user:alice")}
		require.False(t, e.resolve(t, g, tuples, "document:2", "viewer", "user:alice", nil))
	})
}

func TestWeightedResolverIntegration_UnionGroupWithUserset(t *testing.T) {
	e := setupResolveEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type group
			relations
				define member: [user]
		type document
			relations
				define editor: [user]
				define viewer: [user, group#member] or editor`)

	t.Run("granted_via_direct", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "user:alice")}
		require.True(t, e.resolve(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("granted_via_editor", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "editor", "user:alice")}
		require.True(t, e.resolve(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("granted_via_group", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{
			tuple.NewTupleKey("document:1", "viewer", "group:eng#member"),
			tuple.NewTupleKey("group:eng", "member", "user:alice"),
		}
		require.True(t, e.resolve(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("denied", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "group:eng#member")}
		require.False(t, e.resolve(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
}

func TestWeightedResolverIntegration_IntersectionGroupWithTTU(t *testing.T) {
	e := setupResolveEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type folder
			relations
				define viewer: [user]
		type document
			relations
				define parent: [folder]
				define allowed: [user]
				define can_view: [user] and allowed and viewer from parent`)

	all := []*openfgav1.TupleKey{
		tuple.NewTupleKey("document:1", "parent", "folder:1"),
		tuple.NewTupleKey("document:1", "can_view", "user:alice"),
		tuple.NewTupleKey("document:1", "allowed", "user:alice"),
		tuple.NewTupleKey("folder:1", "viewer", "user:alice"),
	}
	without := func(i int) []*openfgav1.TupleKey {
		out := append([]*openfgav1.TupleKey{}, all[:i]...)
		return append(out, all[i+1:]...)
	}

	t.Run("granted_all_operands", func(t *testing.T) {
		require.True(t, e.resolve(t, g, all, "document:1", "can_view", "user:alice", nil))
	})
	t.Run("denied_missing_direct", func(t *testing.T) {
		require.False(t, e.resolve(t, g, without(1), "document:1", "can_view", "user:alice", nil))
	})
	t.Run("denied_missing_allowed", func(t *testing.T) {
		require.False(t, e.resolve(t, g, without(2), "document:1", "can_view", "user:alice", nil))
	})
	t.Run("denied_missing_parent_viewer", func(t *testing.T) {
		require.False(t, e.resolve(t, g, without(3), "document:1", "can_view", "user:alice", nil))
	})
	t.Run("denied_other_user", func(t *testing.T) {
		require.False(t, e.resolve(t, g, all, "document:1", "can_view", "user:bob", nil))
	})
}

func TestWeightedResolverIntegration_ExclusionGroupBase(t *testing.T) {
	e := setupResolveEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type folder
			relations
				define blocked: [user]
		type document
			relations
				define parent: [folder]
				define editor: [user]
				define viewer: [user]
				define can_view: (viewer or editor) but not blocked from parent`)

	parent := tuple.NewTupleKey("document:1", "parent", "folder:1")
	blocked := tuple.NewTupleKey("folder:1", "blocked", "user:alice")

	t.Run("granted_via_viewer", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{parent, tuple.NewTupleKey("document:1", "viewer", "user:alice")}
		require.True(t, e.resolve(t, g, tuples, "document:1", "can_view", "user:alice", nil))
	})
	t.Run("granted_via_editor", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{parent, tuple.NewTupleKey("document:1", "editor", "user:alice")}
		require.True(t, e.resolve(t, g, tuples, "document:1", "can_view", "user:alice", nil))
	})
	t.Run("denied_blocked", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{parent, blocked, tuple.NewTupleKey("document:1", "editor", "user:alice")}
		require.False(t, e.resolve(t, g, tuples, "document:1", "can_view", "user:alice", nil))
	})
	t.Run("denied_no_base", func(t *testing.T) {
		require.False(t, e.resolve(t, g, []*openfgav1.TupleKey{parent}, "document:1", "can_view", "user:alice", nil))
	})
}

// TestWeightedResolverIntegration_ExclusionGroupSubtract pins that a weight-1 group in the subtract
// position stays the subtract even though the base is heavier.
func TestWeightedResolverIntegration_ExclusionGroupSubtract(t *testing.T) {
	e := setupResolveEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type folder
			relations
				define viewer: [user]
		type document
			relations
				define parent: [folder]
				define blocked: [user]
				define banned: [user]
				define can_view: viewer from parent but not (blocked or banned)`)

	base := []*openfgav1.TupleKey{
		tuple.NewTupleKey("document:1", "parent", "folder:1"),
		tuple.NewTupleKey("folder:1", "viewer", "user:alice"),
	}

	t.Run("granted", func(t *testing.T) {
		require.True(t, e.resolve(t, g, base, "document:1", "can_view", "user:alice", nil))
	})
	t.Run("denied_blocked", func(t *testing.T) {
		tuples := append([]*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "blocked", "user:alice")}, base...)
		require.False(t, e.resolve(t, g, tuples, "document:1", "can_view", "user:alice", nil))
	})
	t.Run("denied_banned", func(t *testing.T) {
		tuples := append([]*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "banned", "user:alice")}, base...)
		require.False(t, e.resolve(t, g, tuples, "document:1", "can_view", "user:alice", nil))
	})
	t.Run("denied_subtract_without_base", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "blocked", "user:alice")}
		require.False(t, e.resolve(t, g, tuples, "document:1", "can_view", "user:alice", nil))
	})
}

// TestWeightedResolverIntegration_ExclusionGroupInUnion covers an all-weight-1 exclusion, resolved as
// GroupEdge{base, subtract}, alongside a TTU in a union.
func TestWeightedResolverIntegration_ExclusionGroupInUnion(t *testing.T) {
	e := setupResolveEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type folder
			relations
				define viewer: [user]
		type document
			relations
				define parent: [folder]
				define blocked: [user]
				define viewer: [user]
				define can_view: (viewer but not blocked) or viewer from parent`)

	parent := tuple.NewTupleKey("document:1", "parent", "folder:1")
	viewer := tuple.NewTupleKey("document:1", "viewer", "user:alice")
	blocked := tuple.NewTupleKey("document:1", "blocked", "user:alice")

	t.Run("granted_via_exclusion", func(t *testing.T) {
		require.True(t, e.resolve(t, g, []*openfgav1.TupleKey{parent, viewer}, "document:1", "can_view", "user:alice", nil))
	})
	t.Run("denied_blocked", func(t *testing.T) {
		require.False(t, e.resolve(t, g, []*openfgav1.TupleKey{parent, viewer, blocked}, "document:1", "can_view", "user:alice", nil))
	})
	t.Run("denied_blocked_only", func(t *testing.T) {
		require.False(t, e.resolve(t, g, []*openfgav1.TupleKey{parent, blocked}, "document:1", "can_view", "user:alice", nil))
	})
	t.Run("granted_blocked_but_via_parent", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{parent, viewer, blocked, tuple.NewTupleKey("folder:1", "viewer", "user:alice")}
		require.True(t, e.resolve(t, g, tuples, "document:1", "can_view", "user:alice", nil))
	})
}

// TestWeightedResolverIntegration_ExclusionUsersetUnreachableSubtract cross-checks a userset subject that
// a nested exclusion's subtract arm can't reach.
func TestWeightedResolverIntegration_ExclusionUsersetUnreachableSubtract(t *testing.T) {
	e := setupResolveEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type group
			relations
				define member: [user]
		type document
			relations
				define allowed: [user, group#member]
				define banned: [user]
				define owner: [user, group#member]
				define viewer: (allowed but not banned) or owner`)

	t.Run("userset_errors", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "allowed", "group:x#member")}
		_, err := e.tryResolve(t, g, tuples, "document:1", "viewer", "group:x#member", nil)
		require.ErrorIs(t, err, ErrUsersetInvalidRequest)
	})
	t.Run("user_granted", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "allowed", "user:alice")}
		require.True(t, e.resolve(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
	t.Run("user_denied_banned", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{
			tuple.NewTupleKey("document:1", "allowed", "user:alice"),
			tuple.NewTupleKey("document:1", "banned", "user:alice"),
		}
		require.False(t, e.resolve(t, g, tuples, "document:1", "viewer", "user:alice", nil))
	})
}

func TestWeightedResolverIntegration_ConditionedGroupWithTTU(t *testing.T) {
	e := setupResolveEnv(t)
	g := mustGraph(t, `
		model
			schema 1.1
		type user
		type folder
			relations
				define viewer: [user]
		type document
			relations
				define parent: [folder]
				define editor: [user]
				define viewer: [user with xcond] or editor or viewer from parent
		condition xcond(x: int) {
			x < 100
		}`)

	parent := tuple.NewTupleKey("document:1", "parent", "folder:1")
	conditioned := tuple.NewTupleKeyWithCondition("document:1", "viewer", "user:alice", "xcond", nil)

	t.Run("granted_condition_met", func(t *testing.T) {
		require.True(t, e.resolve(t, g, []*openfgav1.TupleKey{parent, conditioned}, "document:1", "viewer", "user:alice", map[string]any{"x": 1}))
	})
	t.Run("denied_condition_unmet", func(t *testing.T) {
		require.False(t, e.resolve(t, g, []*openfgav1.TupleKey{parent, conditioned}, "document:1", "viewer", "user:alice", map[string]any{"x": 500}))
	})
	t.Run("granted_condition_unmet_but_editor", func(t *testing.T) {
		tuples := []*openfgav1.TupleKey{parent, conditioned, tuple.NewTupleKey("document:1", "editor", "user:alice")}
		require.True(t, e.resolve(t, g, tuples, "document:1", "viewer", "user:alice", map[string]any{"x": 500}))
	})
}

// TestWeightedResolverIntegration_ContextualTuplePrecedence cross-checks that a contextual tuple with a
// false condition overrides a stored tuple with the same key. `editor`'s restriction selects the
// query path.
func TestWeightedResolverIntegration_ContextualTuplePrecedence(t *testing.T) {
	e := setupResolveEnv(t)

	for _, editor := range []string{"[user]", "[user with cond]"} {
		g := mustGraph(t, `
			model
				schema 1.1
			type user
			type document
				relations
					define editor: `+editor+`
					define viewer: [user, user with cond, user:*, user:* with cond] or editor
			condition cond(x: int) { x > 0 }`)

		for _, user := range []string{"user:alice", "user:*"} {
			stored := tuple.NewTupleKey("document:1", "viewer", user)
			ctxTuple := func(x int) *openfgav1.TupleKey {
				return tuple.NewTupleKeyWithCondition("document:1", "viewer", user, "cond", testutils.MustNewStruct(t, map[string]any{"x": x}))
			}

			t.Run("editor_"+editor+"/"+user, func(t *testing.T) {
				t.Run("denied_when_contextual_condition_false", func(t *testing.T) {
					require.False(t, e.resolve(t, g, []*openfgav1.TupleKey{stored}, "document:1", "viewer", "user:alice", nil, ctxTuple(0)))
				})
				t.Run("granted_when_contextual_condition_true", func(t *testing.T) {
					require.True(t, e.resolve(t, g, nil, "document:1", "viewer", "user:alice", nil, ctxTuple(1)))
				})
				t.Run("granted_by_editor_despite_false_contextual", func(t *testing.T) {
					tuples := []*openfgav1.TupleKey{stored, tuple.NewTupleKeyWithCondition("document:1", "editor", "user:alice", "cond", testutils.MustNewStruct(t, map[string]any{"x": 1}))}
					if editor == "[user]" {
						tuples[1] = tuple.NewTupleKey("document:1", "editor", "user:alice")
					}
					require.True(t, e.resolve(t, g, tuples, "document:1", "viewer", "user:alice", nil, ctxTuple(0)))
				})
			})
		}
	}
}
