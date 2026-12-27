package check

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"
	"github.com/openfga/language/pkg/go/graph"

	"github.com/openfga/openfga/internal/modelgraph"
	"github.com/openfga/openfga/pkg/storage"
	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/adapter/ast"
	"github.com/openfga/openfga/pkg/testutils"
	"github.com/openfga/openfga/pkg/tuple"
)

// fakeSolver records the call it receives and returns canned results.
type fakeSolver struct {
	calls     int
	subp      ast.Subproblem
	subjectID string
	objectIDs []string

	allowed bool
	rows    []adapter.TupleRow
	err     error
}

func (f *fakeSolver) Solve(_ context.Context, _ string, subp ast.Subproblem, subjectID string, objectIDs ...string) (bool, []adapter.TupleRow, error) {
	f.calls++
	f.subp, f.subjectID, f.objectIDs = subp, subjectID, objectIDs
	return f.allowed, f.rows, f.err
}

// stubSolverDatastore is a datastore whose only capability is returning solver.
type stubSolverDatastore struct {
	storage.RelationshipTupleReader
	solver adapter.Solver
}

func (d *stubSolverDatastore) Solver(openfgav1.ConsistencyPreference) adapter.Solver {
	return d.solver
}

// runWeighted executes the weighted strategy on the edges leaving document:1#viewer, the way
// ResolveUnion hands them to a group strategy.
func runWeighted(t *testing.T, dsl, user string, solver *fakeSolver) (*Response, error) {
	t.Helper()

	const object, relation = "document:1", "viewer"
	model, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(dsl))
	require.NoError(t, err)

	req, err := NewRequest(RequestParams{
		StoreID:  "store1",
		Model:    model,
		TupleKey: tuple.NewTupleKey(object, relation, user),
	})
	require.NoError(t, err)

	node, ok := model.GetNodeByID(tuple.ToObjectRelationString(tuple.GetType(object), relation))
	require.True(t, ok)
	edges, err := model.FlattenNode(node, req.GetUserType(), req.IsTypedWildcard(), "")
	require.NoError(t, err)

	strategy := NewWeighted(model, &stubSolverDatastore{solver: solver})
	return strategy.ExecuteOperator(context.Background(), req, &LogicalEdge{
		Node:     node,
		Operator: graph.UnionOperator,
		Edges:    edges,
	})
}

func TestWeightedStrategy_RewriteShape(t *testing.T) {
	tests := []struct {
		name     string
		dsl      string
		user     string
		expected []ast.RewriteNode
	}{
		{
			name: "single_direct_assignment",
			dsl: `
				model
					schema 1.1
				type user
				type document
					relations
						define viewer: [user]`,
			user: "user:alice",
			expected: []ast.RewriteNode{
				{Kind: ast.RewriteThis, SubjectType: "user"},
			},
		},
		{
			name: "public_wildcard_is_a_sibling_leaf",
			dsl: `
				model
					schema 1.1
				type user
				type document
					relations
						define viewer: [user, user:*]`,
			user: "user:alice",
			expected: []ast.RewriteNode{
				{Kind: ast.RewriteUnion, Children: []int32{1, 2}},
				{Kind: ast.RewriteThis, SubjectType: "user"},
				{Kind: ast.RewriteThis, SubjectType: "user:*"},
			},
		},
		{
			name: "userset_subject",
			dsl: `
				model
					schema 1.1
				type user
				type group
					relations
						define member: [user]
				type document
					relations
						define viewer: [group#member]`,
			user: "group:eng#member",
			expected: []ast.RewriteNode{
				{Kind: ast.RewriteThis, SubjectType: "group", SubjectRelation: "member"},
			},
		},
		{
			name: "intersection_and_exclusion",
			dsl: `
				model
					schema 1.1
				type user
				type document
					relations
						define owner: [user]
						define editor: [user]
						define viewer: ([user] and owner) but not editor`,
			user: "user:alice",
			expected: []ast.RewriteNode{
				{Kind: ast.RewriteExclusion, Children: []int32{1, 4}},
				{Kind: ast.RewriteIntersection, Children: []int32{2, 3}},
				{Kind: ast.RewriteThis, SubjectType: "user"},
				{Kind: ast.RewriteComputed, Relation: "owner", SubjectType: "user"},
				{Kind: ast.RewriteComputed, Relation: "editor", SubjectType: "user"},
			},
		},
		{
			name: "condition_is_carried_on_the_leaf",
			dsl: `
				model
					schema 1.1
				type user
				type document
					relations
						define viewer: [user with cond]
				condition cond(x: int) { x > 0 }`,
			user: "user:alice",
			expected: []ast.RewriteNode{
				{Kind: ast.RewriteThis, SubjectType: "user", Condition: "cond"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			solver := &fakeSolver{allowed: true}
			res, err := runWeighted(t, tc.dsl, tc.user, solver)
			require.NoError(t, err)

			require.Equal(t, 1, solver.calls)
			require.Equal(t, tc.expected, solver.subp.Rewrite)
			require.Equal(t, "document", solver.subp.ObjectType)
			require.Equal(t, "viewer", solver.subp.ObjectRelation)
			require.Equal(t, 1, solver.subp.Weight)
			require.Equal(t, []string{"1"}, solver.objectIDs)
			if tc.name != "condition_is_carried_on_the_leaf" {
				require.False(t, solver.subp.HasConditions)
				require.True(t, res.GetAllowed())
			}
		})
	}
}

func TestWeightedStrategy_UnconditionedReturnsSolverVerdict(t *testing.T) {
	const dsl = `
		model
			schema 1.1
		type user
		type document
			relations
				define viewer: [user]`

	for _, allowed := range []bool{true, false} {
		solver := &fakeSolver{allowed: allowed}
		res, err := runWeighted(t, dsl, "user:alice", solver)
		require.NoError(t, err)
		require.Equal(t, allowed, res.GetAllowed())
		require.Equal(t, "alice", solver.subjectID)
	}
}

func TestWeightedStrategy_SolverErrorPropagates(t *testing.T) {
	const dsl = `
		model
			schema 1.1
		type user
		type document
			relations
				define viewer: [user]`

	boom := errors.New("boom")
	_, err := runWeighted(t, dsl, "user:alice", &fakeSolver{err: boom})
	require.ErrorIs(t, err, boom)
}

// A branch that cannot reach the subject is dropped; if nothing is left no read happens.
func TestWeightedStrategy_UnreachableBranchesAreDropped(t *testing.T) {
	const dsl = `
		model
			schema 1.1
		type user
		type employee
		type document
			relations
				define owner: [employee]
				define viewer: [user] or owner`

	solver := &fakeSolver{allowed: true}
	_, err := runWeighted(t, dsl, "user:alice", solver)
	require.NoError(t, err)
	// owner can't reach user, so the union collapses to the single direct assignment.
	require.Equal(t, []ast.RewriteNode{
		{Kind: ast.RewriteThis, SubjectType: "user"},
	}, solver.subp.Rewrite)
}

func TestWeightedStrategy_ExclusionWithUnreachableSubtractIsJustTheBase(t *testing.T) {
	const dsl = `
		model
			schema 1.1
		type user
		type employee
		type document
			relations
				define blocked: [employee]
				define viewer: [user] but not blocked`

	solver := &fakeSolver{allowed: true}
	res, err := runWeighted(t, dsl, "user:alice", solver)
	require.NoError(t, err)
	require.True(t, res.GetAllowed())
	require.Equal(t, []ast.RewriteNode{
		{Kind: ast.RewriteThis, SubjectType: "user"},
	}, solver.subp.Rewrite)
}

func TestWeightedStrategy_UsersetSubjectWithUnreachableSubtractIsInvalid(t *testing.T) {
	const dsl = `
		model
			schema 1.1
		type user
		type group
			relations
				define member: [user]
		type document
			relations
				define blocked: [user]
				define viewer: [group#member] but not blocked`

	_, err := runWeighted(t, dsl, "group:eng#member", &fakeSolver{})
	require.ErrorIs(t, err, ErrUsersetInvalidRequest)
}

// With conditions the Solver returns candidate rows and the verdict comes from evaluating them here.
func TestWeightedStrategy_ConditionsAreEvaluatedOnReturnedRows(t *testing.T) {
	const dsl = `
		model
			schema 1.1
		type user
		type document
			relations
				define allowed: [user with cond]
				define blocked: [user with cond]
				define viewer: allowed but not blocked
		condition cond(x: int) { x > 0 }`

	conditionCtx := func(x float64) []byte {
		b, err := proto.Marshal(&structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewNumberValue(x)}})
		require.NoError(t, err)
		return b
	}
	row := func(relation string, x float64) adapter.TupleRow {
		return adapter.TupleRow{ObjectID: "alice", Relation: relation, ConditionName: "cond", ConditionCtx: conditionCtx(x)}
	}

	tests := []struct {
		name     string
		rows     []adapter.TupleRow
		expected bool
	}{
		{"no_rows", nil, false},
		{"base_condition_holds", []adapter.TupleRow{row("allowed", 1)}, true},
		{"base_condition_fails", []adapter.TupleRow{row("allowed", -1)}, false},
		{"subtract_condition_holds", []adapter.TupleRow{row("allowed", 1), row("blocked", 1)}, false},
		{"subtract_condition_fails", []adapter.TupleRow{row("allowed", 1), row("blocked", -1)}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// The Solver's own verdict must be ignored on the conditioned path.
			solver := &fakeSolver{allowed: true, rows: tc.rows}
			res, err := runWeighted(t, dsl, "user:alice", solver)
			require.NoError(t, err)
			require.True(t, solver.subp.HasConditions)
			require.Equal(t, tc.expected, res.GetAllowed())
		})
	}
}

// Like the default strategy, an error in one union branch must not hide another branch that grants access.
func TestWeightedStrategy_UnionErrorDoesNotHideGrantingBranch(t *testing.T) {
	const dsl = `
		model
			schema 1.1
		type user
		type document
			relations
				define owner: [user]
				define viewer: [user with cond] or owner
		condition cond(x: int) { x > 0 }`

	// The context is empty, so evaluating cond fails for lack of x.
	conditionalRow := adapter.TupleRow{ObjectID: "alice", Relation: "viewer", ConditionName: "cond"}
	ownerRow := adapter.TupleRow{ObjectID: "alice", Relation: "owner"}

	t.Run("later_branch_grants", func(t *testing.T) {
		res, err := runWeighted(t, dsl, "user:alice", &fakeSolver{rows: []adapter.TupleRow{conditionalRow, ownerRow}})
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
	t.Run("no_branch_grants", func(t *testing.T) {
		_, err := runWeighted(t, dsl, "user:alice", &fakeSolver{rows: []adapter.TupleRow{conditionalRow}})
		require.Error(t, err)
	})
}

func TestResolver_CanGroupWeightOne(t *testing.T) {
	model, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(`
		model
			schema 1.1
		type user
		type document
			relations
				define viewer: [user]`))
	require.NoError(t, err)

	contextual := []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "user:bob")}

	tests := []struct {
		name             string
		enabled          bool
		solver           adapter.Solver
		contextualTuples []*openfgav1.TupleKey
		expected         bool
	}{
		{"enabled", true, &fakeSolver{}, nil, true},
		{"flag_disabled", false, &fakeSolver{}, nil, false},
		{"datastore_without_solver", true, nil, nil, false},
		{"contextual_tuples", true, &fakeSolver{}, contextual, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req, err := NewRequest(RequestParams{
				StoreID:          "store1",
				Model:            model,
				TupleKey:         tuple.NewTupleKey("document:1", "viewer", "user:alice"),
				ContextualTuples: tc.contextualTuples,
			})
			require.NoError(t, err)

			r := &Resolver{
				datastore:                    &stubSolverDatastore{solver: tc.solver},
				weightedOptimizationsEnabled: tc.enabled,
			}
			require.Equal(t, tc.expected, r.canGroupWeightOne(context.Background(), req))
		})
	}
}
