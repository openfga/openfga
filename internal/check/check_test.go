package check

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/structpb"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"
	authzGraph "github.com/openfga/language/pkg/go/graph"

	"github.com/openfga/openfga/internal/mocks"
	"github.com/openfga/openfga/internal/modelgraph"
	"github.com/openfga/openfga/internal/planner"
	"github.com/openfga/openfga/pkg/storage"
	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/cache/keys"
	"github.com/openfga/openfga/pkg/storage/memory"
	"github.com/openfga/openfga/pkg/testutils"
	"github.com/openfga/openfga/pkg/tuple"
)

var testKey = func() keys.Key {
	var b keys.Builder
	b.EncodeString("test-key")
	return b.Key()
}()

func TestResolveUnion(t *testing.T) {
	t.Run("cache_hit_on_union", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		// A SQL resolver plus the flag make the weight-1 edges a group cached under NodeCacheKey.
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(&fakeResolver{}).AnyTimes()
		mockCache := mocks.NewMockInMemoryCache[any](ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1
           type user
           type group
             relations
               define member: [user] or admin
               define admin: [user]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:                     mg,
			Datastore:                 mockDatastore,
			Cache:                     mockCache,
			ConcurrencyLimit:          10,
			LastCacheInvalidationTime: time.Now().Add(-time.Hour),
			Planner:                   newDefaultPlanner(ctrl),
			SQLOptimizationsEnabled:   true,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:maria"),
		})
		require.NoError(t, err)

		node, ok := mg.GetNodeByID("group#member")
		require.True(t, ok)

		cachedTrue := &ResponseCacheEntry{
			Res:          &Response{Allowed: true},
			LastModified: time.Now(),
		}

		mockCache.EXPECT().Get(NodeCacheKey(req, node)).Return(cachedTrue).Times(1)

		res, err := resolver.ResolveUnion(context.Background(), req, node, nil)
		require.NoError(t, err)
		require.True(t, res.Allowed)
	})

	t.Run("partial_cache_hits", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		// A SQL resolver plus the flag make the weight-1 edges a group cached under NodeCacheKey.
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(&fakeResolver{}).AnyTimes()
		mockCache := mocks.NewMockInMemoryCache[any](ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1

           type user

           type org
             relations
               define member: [user]

           type group
             relations
               define member: [user] or admin or owner or member from parent
               define admin: [user]
               define owner: [user]
               define parent: [org]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:maria"),
		})
		require.NoError(t, err)

		node, ok := mg.GetNodeByID("group#member")
		require.True(t, ok)

		edges, err := mg.FlattenNode(node, req.GetUserType(), req.IsTypedWildcard(), "")
		require.NoError(t, err)

		// simulate a node cache entry with a nil value.
		mockCache.EXPECT().Get(NodeCacheKey(req, node)).Return(nil).Times(1)

		var i int
		var ttuEdge *authzGraph.WeightedAuthorizationModelEdge
		for _, edge := range edges {
			if edge.GetEdgeType() == authzGraph.TTUEdge {
				ttuEdge = edge
				continue
			}
			edges[i] = edge
			i++
		}
		clear(edges[i:])
		edges = edges[:i]
		require.NotNil(t, ttuEdge)

		mockCache.EXPECT().Get(EdgeCacheKey(req, ttuEdge)).Return(&ResponseCacheEntry{Res: &Response{Allowed: false}, LastModified: time.Now()}).Times(1)

		gomock.InAnyOrder(
			[]*gomock.Call{
				mockCache.EXPECT().Get(EdgeCacheKey(req, edges[0])).Return(nil).Times(1),
				mockCache.EXPECT().Get(EdgeCacheKey(req, edges[1])).Return(nil).Times(1),
				mockCache.EXPECT().Get(EdgeCacheKey(req, edges[2])).Return(nil).Times(1),
			},
		)

		// only the three weight-one edges will call to datastore because the weight-two is cached
		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			DoAndReturn(
				func(
					_ context.Context,
					_ string,
					filter storage.ReadUserTupleFilter,
					_ storage.ReadUserTupleOptions,
				) (*openfgav1.Tuple, error) {
					return &openfgav1.Tuple{Key: tuple.NewTupleKey(filter.Object, filter.Relation, filter.User)}, nil
				}).MaxTimes(3)

		gomock.InAnyOrder(
			[]*gomock.Call{
				mockCache.EXPECT().Set(EdgeCacheKey(req, edges[0]), gomock.Any(), gomock.Any()).MaxTimes(1),
				mockCache.EXPECT().Set(EdgeCacheKey(req, edges[1]), gomock.Any(), gomock.Any()).MaxTimes(1),
				mockCache.EXPECT().Set(EdgeCacheKey(req, edges[2]), gomock.Any(), gomock.Any()).MaxTimes(1),
			},
		)

		mockCache.EXPECT().Set(NodeCacheKey(req, node), gomock.Any(), gomock.Any()).Times(1)

		resolver := New(Config{
			Model:                     mg,
			Datastore:                 mockDatastore,
			Cache:                     mockCache,
			ConcurrencyLimit:          10,
			LastCacheInvalidationTime: time.Now().Add(-time.Hour),
			Planner:                   newDefaultPlanner(ctrl),
			SQLOptimizationsEnabled:   true,
		})

		defaultStrategy := NewDefault(mg, resolver, 10)

		resolver.groupStrategies = map[string]GroupStrategy{
			DefaultStrategyName: defaultStrategy,
		}

		resolver.edgeStrategies = map[string]EdgeStrategy{
			DefaultStrategyName: defaultStrategy,
		}

		res, err := resolver.ResolveUnion(context.Background(), req, node, nil)
		require.NoError(t, err)
		require.True(t, res.Allowed)
	})

	t.Run("caches_all_edges", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		// A SQL resolver plus the flag make the weight-1 edges a group cached under NodeCacheKey.
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(&fakeResolver{}).AnyTimes()
		mockCache := mocks.NewMockInMemoryCache[any](ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1
           type user
           type group
             relations
               define member: [user] or admin
               define admin: [user]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		node, ok := mg.GetNodeByID("group#member")
		require.True(t, ok)

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:maria"),
		})
		require.NoError(t, err)

		edges, err := mg.FlattenNode(node, req.GetUserType(), req.IsTypedWildcard(), "")
		require.NoError(t, err)
		require.Len(t, edges, 2)

		mockCache.EXPECT().Get(NodeCacheKey(req, node)).Return(nil).Times(1)
		mockCache.EXPECT().Get(EdgeCacheKey(req, edges[0])).Return(nil).Times(1)
		mockCache.EXPECT().Get(EdgeCacheKey(req, edges[1])).Return(nil).Times(1)

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			Return(nil, storage.ErrNotFound).Times(2)

		// Both edges (including the one whose relationDefinition matches objectRelation) must be cached.
		gomock.InAnyOrder([]*gomock.Call{
			mockCache.EXPECT().Set(EdgeCacheKey(req, edges[0]), gomock.Any(), gomock.Any()).Times(1),
			mockCache.EXPECT().Set(EdgeCacheKey(req, edges[1]), gomock.Any(), gomock.Any()).Times(1),
		})

		mockCache.EXPECT().Set(NodeCacheKey(req, node), gomock.Any(), gomock.Any()).Times(1)

		resolver := New(Config{
			Model:                     mg,
			Datastore:                 mockDatastore,
			Cache:                     mockCache,
			ConcurrencyLimit:          10,
			LastCacheInvalidationTime: time.Now().Add(-time.Hour),
			Planner:                   newDefaultPlanner(ctrl),
			SQLOptimizationsEnabled:   true,
		})

		res, err := resolver.ResolveUnion(context.Background(), req, node, nil)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})
}

func TestGatherLogicalEdges(t *testing.T) {
	// describe renders each LogicalEdge as a comparable string so results can be asserted
	// with ElementsMatch; ordering is intentionally ignored since GatherLogicalEdges does
	// not preserve edge ordering. A group LogicalEdge is rendered as "group(<operator>):[<sorted to labels>]"
	// and a single LogicalEdge as "single:<to label>".
	describe := func(t *testing.T, les []LogicalEdge) []string {
		t.Helper()
		out := make([]string, 0, len(les))
		for _, le := range les {
			if le.Node == nil {
				require.Len(t, le.Edges, 1, "single LogicalEdge must have exactly one edge")
				out = append(out, "single:"+le.Edges[0].GetTo().GetUniqueLabel())
				continue
			}
			labels := make([]string, 0, len(le.Edges))
			for _, edge := range le.Edges {
				labels = append(labels, edge.GetTo().GetUniqueLabel())
			}
			sort.Strings(labels)
			out = append(out, "group("+le.Operator+"):["+strings.Join(labels, ",")+"]")
		}
		return out
	}

	// newSQLResolver builds a Resolver for which SQL optimizations are available, so weight-1
	// edges are grouped.
	newSQLResolver := func(t *testing.T, mg *modelgraph.AuthorizationModelGraph) *Resolver {
		t.Helper()
		ctrl := gomock.NewController(t)
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(&fakeResolver{}).AnyTimes()
		return New(Config{Model: mg, Datastore: mockDatastore, SQLOptimizationsEnabled: true})
	}

	tests := []struct {
		name     string
		model    string
		object   string
		relation string
		nodeID   string
		numEdges int
		expected []string
	}{
		{
			name: "single_weight_one_edge_returns_single_edge",
			model: `
				model
				  schema 1.1
				type user
				type document
				  relations
				    define viewer: [user]`,
			object:   "document:1",
			relation: "viewer",
			nodeID:   "document#viewer",
			numEdges: 1,
			expected: []string{"single:user"},
		},
		{
			name: "single_weight_two_edge_returns_single_edge",
			model: `
				model
				  schema 1.1
				type user
				type group
				  relations
				    define member: [user]
				type document
				  relations
				    define viewer: [group#member]`,
			object:   "document:1",
			relation: "viewer",
			nodeID:   "document#viewer",
			numEdges: 1,
			expected: []string{"single:group#member"},
		},
		{
			// node weight-1: all edges are weight-1 and combined into one group LogicalEdge.
			name: "node_weight_one_multiple_edges_returns_single_group_edge",
			model: `
				model
				  schema 1.1
				type user
				type group
				  relations
				    define member: [user] or admin
				    define admin: [user]`,
			object:   "group:1",
			relation: "member",
			nodeID:   "group#member",
			numEdges: 2,
			expected: []string{"group(union):[user,user]"},
		},
		{
			// node weight > 1 with no weight-1 edges: every edge becomes its own single LogicalEdge.
			name: "split_zero_weight_one_edges",
			model: `
				model
				  schema 1.1
				type user
				type group
				  relations
				    define member: [user]
				type team
				  relations
				    define member: [user]
				type document
				  relations
				    define viewer: [group#member, team#member]`,
			object:   "document:1",
			relation: "viewer",
			nodeID:   "document#viewer",
			numEdges: 2,
			expected: []string{"single:group#member", "single:team#member"},
		},
		{
			// node weight > 1 with exactly one weight-1 edge: the lone weight-1 edge becomes a
			// single LogicalEdge (not a group LogicalEdge), alongside the weight-2 edge as its own single LogicalEdge.
			name: "split_single_weight_one_edge",
			model: `
				model
				  schema 1.1
				type user
				type group
				  relations
				    define member: [user]
				type document
				  relations
				    define viewer: [user, group#member]`,
			object:   "document:1",
			relation: "viewer",
			nodeID:   "document#viewer",
			numEdges: 2,
			expected: []string{"single:user", "single:group#member"},
		},
		{
			// node weight > 1 with two weight-1 edges: the weight-1 edges are combined into a
			// one group LogicalEdge, and the weight-2 edge is its own single LogicalEdge.
			name: "split_multiple_weight_one_edges",
			model: `
				model
				  schema 1.1
				type user
				type group
				  relations
				    define member: [user]
				type document
				  relations
				    define viewer: [user, user:*, group#member]`,
			object:   "document:1",
			relation: "viewer",
			nodeID:   "document#viewer",
			numEdges: 3,
			expected: []string{"group(union):[user,user:*]", "single:group#member"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mg, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(tt.model))
			require.NoError(t, err)

			resolver := newSQLResolver(t, mg)

			req, err := NewRequest(RequestParams{
				StoreID:  ulid.Make().String(),
				Model:    mg,
				TupleKey: tuple.NewTupleKey(tt.object, tt.relation, "user:alice"),
			})
			require.NoError(t, err)

			node, ok := mg.GetNodeByID(tt.nodeID)
			require.True(t, ok)

			edges, err := mg.FlattenNode(node, "user", false, "")
			require.NoError(t, err)
			require.Len(t, edges, tt.numEdges)

			require.ElementsMatch(t, tt.expected, describe(t, resolver.GatherLogicalEdges(context.Background(), req, node, authzGraph.UnionOperator, edges)))
		})
	}

	t.Run("empty_edges_returns_no_logical_edges", func(t *testing.T) {
		mg, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(`
			model
			  schema 1.1
			type user
			type group
			  relations
			    define member: [user]
			type document
			  relations
			    define viewer: [group#member]`))
		require.NoError(t, err)

		resolver := New(Config{Model: mg})

		req, err := NewRequest(RequestParams{
			StoreID:  ulid.Make().String(),
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:alice"),
		})
		require.NoError(t, err)

		node, ok := mg.GetNodeByID("document#viewer")
		require.True(t, ok)

		require.Empty(t, resolver.GatherLogicalEdges(context.Background(), req, node, authzGraph.UnionOperator, nil))
	})

	t.Run("without_grouping_returns_single_edges_in_order", func(t *testing.T) {
		mg, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(`
			model
			  schema 1.1
			type user
			type group
			  relations
			    define member: [user]
			type document
			  relations
			    define viewer: [user, user:*, group#member]`))
		require.NoError(t, err)

		node, ok := mg.GetNodeByID("document#viewer")
		require.True(t, ok)

		edges, err := mg.FlattenNode(node, "user", false, "")
		require.NoError(t, err)
		require.Len(t, edges, 3)

		tests := []struct {
			name        string
			sqlEnabled  bool
			sqlResolver adapter.Resolver
			planDecided bool
		}{
			{name: "flag_disabled", sqlEnabled: false, sqlResolver: &fakeResolver{}},
			{name: "no_sql_resolver", sqlEnabled: true, sqlResolver: nil},
			// inside a planned weight-1 group the nested operators must not be grouped (and planned) again
			{name: "weight_one_plan_already_decided", sqlEnabled: true, sqlResolver: &fakeResolver{}, planDecided: true},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
				mockDatastore.EXPECT().Resolver(gomock.Any()).Return(tt.sqlResolver).AnyTimes()

				resolver := New(Config{Model: mg, Datastore: mockDatastore, SQLOptimizationsEnabled: tt.sqlEnabled})

				req, err := NewRequest(RequestParams{
					StoreID:  ulid.Make().String(),
					Model:    mg,
					TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:alice"),
				})
				require.NoError(t, err)

				ctx := context.Background()
				if tt.planDecided {
					ctx = withWeightOnePlanDecided(ctx, req)
				}

				logicalEdges := resolver.GatherLogicalEdges(ctx, req, node, authzGraph.UnionOperator, edges)
				require.Len(t, logicalEdges, len(edges))
				for i, le := range logicalEdges {
					require.Nil(t, le.Node)
					require.Equal(t, []*authzGraph.WeightedAuthorizationModelEdge{edges[i]}, le.Edges)
				}
			})
		}
	})

	t.Run("plan_decided_only_applies_to_the_same_request", func(t *testing.T) {
		// A dispatched subproblem (e.g. the TTU in `... or viewer from parent`) gets its own *Request,
		// so a context marked for the parent request must not stop it from grouping (and planning).
		mg, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(`
			model
			  schema 1.1
			type user
			type document
			  relations
			    define editor: [user]
			    define viewer: [user] or editor`))
		require.NoError(t, err)

		node, ok := mg.GetNodeByID("document#viewer")
		require.True(t, ok)
		edges, err := mg.FlattenNode(node, "user", false, "")
		require.NoError(t, err)
		require.Len(t, edges, 2)

		resolver := newSQLResolver(t, mg)
		req, err := NewRequest(RequestParams{
			StoreID:  ulid.Make().String(),
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:alice"),
		})
		require.NoError(t, err)
		childReq := req.cloneWithTupleKey(tuple.NewTupleKey("document:2", "viewer", "user:alice"))

		ctx := withWeightOnePlanDecided(context.Background(), req)

		require.Equal(t, []string{"single:user", "single:user"}, describe(t, resolver.GatherLogicalEdges(ctx, req, node, authzGraph.UnionOperator, edges)))
		require.Equal(t, []string{"group(union):[user,user]"}, describe(t, resolver.GatherLogicalEdges(ctx, childReq, node, authzGraph.UnionOperator, edges)))
	})

	t.Run("recursive_flatten_groups_same_weight_one_edges", func(t *testing.T) {
		// A group LogicalEdge is cached under NodeCacheKey(node), so ResolveRecursive (which flattens
		// node while skipping the recursive relation) must group the same weight-1 edges that
		// ResolveUnion's full flatten of node would.
		models := map[string]string{
			"recursive_ttu": `
				model
				  schema 1.1
				type user
				type document
				  relations
				    define parent: [document]
				    define viewer: [user, user:*] or viewer from parent`,
			"recursive_userset": `
				model
				  schema 1.1
				type user
				type document
				  relations
				    define viewer: [user, user:*, document#viewer]`,
			"recursive_ttu_with_computed_operand": `
				model
				  schema 1.1
				type user
				type document
				  relations
				    define parent: [document]
				    define editor: [user]
				    define viewer: [user, user:*] or editor or viewer from parent`,
		}

		for name, model := range models {
			t.Run(name, func(t *testing.T) {
				mg, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(model))
				require.NoError(t, err)

				resolver := newSQLResolver(t, mg)

				req, err := NewRequest(RequestParams{
					StoreID:  ulid.Make().String(),
					Model:    mg,
					TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:alice"),
				})
				require.NoError(t, err)

				node, ok := mg.GetNodeByID("document#viewer")
				require.True(t, ok)

				recursiveEdge, _ := mg.CanApplyRecursion(node, "user", true)
				require.NotNil(t, recursiveEdge)
				// ResolveRecursive groups under recursiveEdge.GetTo(); it shares node's cache key.
				require.Equal(t, node.GetUniqueLabel(), recursiveEdge.GetTo().GetUniqueLabel())

				fullEdges, err := mg.FlattenNode(node, "user", false, "")
				require.NoError(t, err)
				nonRecursiveEdges, err := mg.FlattenNode(recursiveEdge.GetTo(), "user", false, recursiveEdge.GetRecursiveRelation())
				require.NoError(t, err)

				fullWeightOne, _ := resolver.SplitWeightOne(context.Background(), req, node, fullEdges)
				nonRecursiveWeightOne, _ := resolver.SplitWeightOne(context.Background(), req, recursiveEdge.GetTo(), nonRecursiveEdges)
				require.GreaterOrEqual(t, len(fullWeightOne), 2)
				require.ElementsMatch(t, fullWeightOne, nonRecursiveWeightOne)
			})
		}
	})
}

func TestResolveUnionEdges(t *testing.T) {
	t.Run("short_circuit_on_first_true", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1
           type user
           type group
             relations
               define member: [user] or admin
               define admin: [user]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		// First edge returns true - should short circuit
		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, _ string, filter storage.ReadUserTupleFilter, _ storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
				if filter.Relation == "admin" {
					return nil, storage.ErrNotFound
				}
				return &openfgav1.Tuple{Key: tuple.NewTupleKey("group:1", "member", "user:maria")}, nil
			}).MinTimes(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:maria"),
		})
		require.NoError(t, err)

		node, ok := mg.GetNodeByID("group#member")
		require.True(t, ok)

		edges, err := mg.FlattenNode(node, "user", false, "")
		require.NoError(t, err)
		require.True(t, ok)

		logicalEdges := resolver.GatherLogicalEdges(context.Background(), req, node, authzGraph.UnionOperator, edges)

		res, err := resolver.ResolveUnionEdges(context.Background(), req, logicalEdges, nil)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("all_edges_false", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1
           type user
           type group
             relations
               define member: [user] or admin
               define admin: [user]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		// Both edges return false (not found)
		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			Return(nil, storage.ErrNotFound).Times(2)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:maria"),
		})
		require.NoError(t, err)

		node, ok := mg.GetNodeByID("group#member")
		require.True(t, ok)

		edges, err := mg.FlattenNode(node, "user", false, "")
		require.NoError(t, err)
		require.True(t, ok)

		logicalEdges := resolver.GatherLogicalEdges(context.Background(), req, node, authzGraph.UnionOperator, edges)

		res, err := resolver.ResolveUnionEdges(context.Background(), req, logicalEdges, nil)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("error_on_one_edge_returns_error_when_all_fail", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1
           type user
           type group
             relations
               define member: [user] or admin
               define admin: [user]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedErr := errors.New("database error")
		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			Return(nil, expectedErr).MinTimes(1).MaxTimes(2)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:maria"),
		})
		require.NoError(t, err)

		node, ok := mg.GetNodeByID("group#member")
		require.True(t, ok)

		edges, err := mg.FlattenNode(node, "user", false, "")
		require.NoError(t, err)
		require.True(t, ok)

		logicalEdges := resolver.GatherLogicalEdges(context.Background(), req, node, authzGraph.UnionOperator, edges)

		res, err := resolver.ResolveUnionEdges(context.Background(), req, logicalEdges, nil)
		require.Error(t, err)
		require.ErrorIs(t, err, expectedErr)
		require.False(t, res.GetAllowed())
	})

	t.Run("context_cancelled", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockCache := mocks.NewMockInMemoryCache[any](ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1
           type user
           type group
             relations
               define member: [user] or admin
               define admin: [user]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())

		node, ok := mg.GetNodeByID("group#member")
		require.True(t, ok)

		edges, err := mg.FlattenNode(node, "user", false, "")
		require.NoError(t, err)
		require.Len(t, edges, 2)
		require.True(t, ok)

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:maria"),
		})
		require.NoError(t, err)

		// SQL optimizations are off, so the edges are not grouped and only edge keys are looked up.
		mockCache.EXPECT().Get(EdgeCacheKey(req, edges[0])).Return(nil).Times(1)
		mockCache.EXPECT().Get(EdgeCacheKey(req, edges[1])).Return(nil).Times(1)

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			DoAndReturn(func(ctx context.Context, _ string, _ storage.ReadUserTupleFilter, _ storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
				cancel()
				return nil, ctx.Err()
			}).MaxTimes(2)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            mockCache,
			ConcurrencyLimit: 10,
		})

		logicalEdges := resolver.GatherLogicalEdges(context.Background(), req, node, authzGraph.UnionOperator, edges)

		res, err := resolver.ResolveUnionEdges(ctx, req, logicalEdges, nil)
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, res)
	})

	t.Run("invalid_logical_edge_returns_error_before_resolving", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		// No datastore expectations: no edge may be resolved once an invalid edge is found.
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockCache := mocks.NewMockInMemoryCache[any](ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1
           type user
           type group
             relations
               define member: [user] or admin
               define admin: [user]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            mockCache,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:maria"),
		})
		require.NoError(t, err)

		node, ok := mg.GetNodeByID("group#member")
		require.True(t, ok)

		edges, err := mg.FlattenNode(node, "user", false, "")
		require.NoError(t, err)
		require.Len(t, edges, 2)

		// Only the valid single edge is cache-checked before the invalid edge aborts the union.
		mockCache.EXPECT().Get(EdgeCacheKey(req, edges[0])).Return(nil).Times(1)

		logicalEdges := []LogicalEdge{
			{Edges: []*authzGraph.WeightedAuthorizationModelEdge{edges[0]}},
			{Edges: edges}, // more than one edge without a Node
		}

		res, err := resolver.ResolveUnionEdges(context.Background(), req, logicalEdges, nil)
		require.ErrorIs(t, err, ErrInvalidLogicalEdge)
		require.Nil(t, res)
	})

	t.Run("empty_edges", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockCache := mocks.NewMockInMemoryCache[any](ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1
           type user
             relations
               define self: [user]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            mockCache,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("user:1", "self", "user:maria"),
		})
		require.NoError(t, err)

		res, err := resolver.ResolveUnionEdges(context.Background(), req, []LogicalEdge{}, nil)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("partial_wildcard", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1
           type user
           type group
             relations
               define member: [user:*] or admin
               define admin: [user]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		// First edge returns true - should short circuit
		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, _ string, filter storage.ReadUsersetTuplesFilter, _ storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
				if filter.Relation == "member" {
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("group:1", "member", "user:*")}}), nil
				}
				return nil, storage.ErrNotFound
			}).MaxTimes(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:*"),
		})
		require.NoError(t, err)

		node, ok := mg.GetNodeByID("group#member")
		require.True(t, ok)

		edges, err := mg.FlattenNode(node, "user", true, "")
		require.NoError(t, err)
		require.Len(t, edges, 1)

		logicalEdges := resolver.GatherLogicalEdges(context.Background(), req, node, authzGraph.UnionOperator, edges)

		res, err := resolver.ResolveUnionEdges(context.Background(), req, logicalEdges, nil)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("no_wildcard", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1
           type user
           type group
             relations
               define member: [user] or admin
               define admin: [user]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:*"),
		})
		require.NoError(t, err)

		node, ok := mg.GetNodeByID("group#member")
		require.True(t, ok)

		edges, err := mg.FlattenNode(node, "user", true, "")
		require.NoError(t, err)
		require.Empty(t, edges)

		logicalEdges := resolver.GatherLogicalEdges(context.Background(), req, node, authzGraph.UnionOperator, edges)

		res, err := resolver.ResolveUnionEdges(context.Background(), req, logicalEdges, nil)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("cancelled_context_does_not_write_to_cache", func(t *testing.T) {
		// Regression: goroutines must not write to cache when the context is cancelled,
		// even when ResolveEdge returns ({false}, nil).
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockCache := mocks.NewMockInMemoryCache[any](ctrl)
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)

		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1
           type user
           type group
             relations
               define member: [user, group#member]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:                     mg,
			Datastore:                 mockDatastore,
			Cache:                     mockCache,
			CacheTTL:                  10 * time.Second,
			LastCacheInvalidationTime: time.Now().Add(-time.Hour),
			ConcurrencyLimit:          10,
			Planner:                   planner.New(&planner.Config{}),
			// Inject a strategy that always returns ({false}, nil) unconditionally,
			// directly simulating what DefaultStrategy.execute produces under the select race —
			// ctx.Err() == nil is the only thing blocking the cache write.
			EdgeStrategies: map[string]EdgeStrategy{
				DefaultStrategyName:   &alwaysFalseNilErrStrategy{},
				WeightTwoStrategyName: &alwaysFalseNilErrStrategy{},
				RecursiveStrategyName: &alwaysFalseNilErrStrategy{},
			},
		})

		req, reqErr := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:maria"),
		})
		require.NoError(t, reqErr)

		node, ok := mg.GetNodeByID("group#member")
		require.True(t, ok)
		edges, flatErr := mg.FlattenNode(node, "user", false, "")
		require.NoError(t, flatErr)
		require.NotEmpty(t, edges) // ensures goroutines are actually dispatched

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		logicalEdges := resolver.GatherLogicalEdges(context.Background(), req, node, authzGraph.UnionOperator, edges)

		_, err = resolver.ResolveUnionEdges(ctx, req, logicalEdges, nil)
		require.ErrorIs(t, err, context.Canceled)
	})
}

// sqlCapableReader reports a non-nil SQL resolver so the Resolver builds group LogicalEdges,
// while every tuple read still goes to the wrapped datastore.
type sqlCapableReader struct {
	storage.RelationshipTupleReader
}

func (sqlCapableReader) Resolver(openfgav1.ConsistencyPreference) adapter.Resolver {
	return &fakeResolver{}
}

// newDefaultPlanner returns a planner that always selects DefaultPlan, so group LogicalEdges
// resolve through DefaultStrategy.
func newDefaultPlanner(ctrl *gomock.Controller) *mocks.MockManager {
	selector := mocks.NewMockSelector(ctrl)
	selector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
	selector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

	manager := mocks.NewMockManager(ctrl)
	manager.EXPECT().GetPlanSelector(gomock.Any()).Return(selector).AnyTimes()
	return manager
}

// alwaysFalseNilErrStrategy simulates DefaultStrategy.execute returning ({false}, nil)
// under the select race on context cancellation — the exact value that would be cached.
// If non-nil, done is called via defer just before the strategy returns, providing the
// closest available synchronization point to the cache-write decision in check.go.
type alwaysFalseNilErrStrategy struct {
	done func()
}

func (s *alwaysFalseNilErrStrategy) Resolve(_ context.Context, _ *Request, _ *authzGraph.WeightedAuthorizationModelEdge, _ storage.TupleKeyIterator, _ *sync.Map) (*Response, error) {
	return &Response{}, nil
}

func (s *alwaysFalseNilErrStrategy) Userset(_ context.Context, _ *Request, _ *authzGraph.WeightedAuthorizationModelEdge, _ storage.TupleKeyIterator, _ *sync.Map) (*Response, error) {
	if s.done != nil {
		defer s.done()
	}
	return &Response{Allowed: false}, nil
}

func (s *alwaysFalseNilErrStrategy) TTU(_ context.Context, _ *Request, _ *authzGraph.WeightedAuthorizationModelEdge, _ storage.TupleKeyIterator, _ *sync.Map) (*Response, error) {
	if s.done != nil {
		defer s.done()
	}
	return &Response{Allowed: false}, nil
}

func TestResolveLogicalEdge_SQLOptimizationsFlag(t *testing.T) {
	// group#member fans out into multiple weight-1 edges. With SQL optimizations on they form a
	// group LogicalEdge that ResolveLogicalEdge plans and routes through a GroupStrategy; with them
	// off, GatherLogicalEdges never groups them, so no planner or strategy is consulted.
	model := testutils.MustTransformDSLToProtoWithID(`
		model
		  schema 1.1
		type user
		type group
		  relations
		    define member: [user] or admin
		    define admin: [user]
	`)

	mg, err := modelgraph.New(model)
	require.NoError(t, err)

	node, ok := mg.GetNodeByID("group#member")
	require.True(t, ok)

	t.Run("flag_off_resolves_edges_directly_and_skips_planner_and_strategies", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()

		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		// A non-nil querier normally makes the SQL strategy eligible; the disabled flag must
		// still resolve the exploded edges directly.
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(&fakeResolver{}).AnyTimes()
		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			Return(&openfgav1.Tuple{Key: tuple.NewTupleKey("group:1", "member", "user:maria")}, nil).
			MinTimes(1).MaxTimes(2)

		// No expectations: neither the planner nor any group strategy may be consulted.
		mockPlanner := mocks.NewMockManager(ctrl)

		defaultStrategy := NewMockGroupStrategy(ctrl)
		sqlStrategy := NewMockGroupStrategy(ctrl)

		resolver := New(Config{
			Model:                   mg,
			Datastore:               mockDatastore,
			Cache:                   storage.NewNoopCache(),
			Planner:                 mockPlanner,
			ConcurrencyLimit:        10,
			SQLOptimizationsEnabled: false,
		})
		resolver.groupStrategies = map[string]GroupStrategy{
			DefaultStrategyName: defaultStrategy,
			SQLStrategyName:     sqlStrategy,
		}

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:maria"),
		})
		require.NoError(t, err)

		res, err := resolver.ResolveUnion(context.Background(), req, node, nil)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("flag_on_offers_sql_candidate_to_planner", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()

		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(&fakeResolver{}).AnyTimes()

		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).Times(1)
		mockSelector.EXPECT().Select(gomock.Any()).DoAndReturn(func(candidates map[string]*planner.PlanConfig) *planner.PlanConfig {
			require.Contains(t, candidates, DefaultStrategyName)
			require.Contains(t, candidates, SQLStrategyName)
			return SQLPlan
		}).Times(1)
		mockSelector.EXPECT().UpdateStats(SQLPlan, gomock.Any()).Times(1)

		defaultStrategy := NewMockGroupStrategy(ctrl)
		sqlStrategy := NewMockGroupStrategy(ctrl)

		sqlStrategy.EXPECT().ExecuteOperator(gomock.Any(), gomock.Any(), gomock.Any()).Return(&Response{Allowed: true}, nil).Times(1)

		resolver := New(Config{
			Model:                   mg,
			Datastore:               mockDatastore,
			Cache:                   storage.NewNoopCache(),
			Planner:                 mockPlanner,
			ConcurrencyLimit:        10,
			SQLOptimizationsEnabled: true,
		})
		resolver.groupStrategies = map[string]GroupStrategy{
			DefaultStrategyName: defaultStrategy,
			SQLStrategyName:     sqlStrategy,
		}

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:maria"),
		})
		require.NoError(t, err)
		edges, err := mg.FlattenNode(node, req.GetUserType(), req.IsTypedWildcard(), "")
		require.NoError(t, err)

		res, err := resolver.ResolveLogicalEdge(context.Background(), req, &LogicalEdge{Node: node, Operator: authzGraph.UnionOperator, Edges: edges}, nil)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
}

func TestResolveRecursive(t *testing.T) {
	t.Run("cancelled_context_does_not_write_to_cache", func(t *testing.T) {
		// Same invariant as ResolveUnionEdges: the goroutine must not write to cache when
		// context is cancelled, even when the strategy returns ({false}, nil).
		// Unlike ResolveUnionEdges (which has pool.Wait()), ResolveRecursive spawns detached
		// goroutines, so ctrl.Finish() must be called explicitly after goroutineDone.Wait().
		//
		// Limitation: goroutineDone fires when the strategy returns, but the cache-write
		// decision (`if ctx.Err() == nil`) executes a few instructions later in check.go.
		// This is not a true happens-before guarantee. The test is correct in practice because
		// the context is pre-cancelled, making ctx.Err() != nil a deterministic constant that
		// the guard always evaluates to false — cache.Set is never reached regardless of
		// scheduling. A regression (guard removed) could go undetected if ctrl.Finish()
		// races ahead of the now-unconditional cache.Set in the goroutine.
		ctrl := gomock.NewController(t)

		storeID := ulid.Make().String()
		mockCache := mocks.NewMockInMemoryCache[any](ctrl)
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)

		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		mockCache.EXPECT().Get(gomock.Any()).Return(nil).AnyTimes()
		mockCache.EXPECT().Set(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1
           type user
           type group
             relations
               define member: [user] or member from parent
               define parent: [group]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		// MinTimes(1) confirms the recursive goroutine reached the datastore, making
		// the Times(0) assertion on Set meaningful rather than vacuous.
		mockDatastore.EXPECT().Read(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			Return(storage.NewStaticTupleIterator(nil), nil).MinTimes(1)
		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			Return(nil, storage.ErrNotFound).AnyTimes()

		var goroutineDone sync.WaitGroup
		goroutineDone.Add(1)
		strategy := &alwaysFalseNilErrStrategy{done: goroutineDone.Done}

		resolver := New(Config{
			Model:                     mg,
			Datastore:                 mockDatastore,
			Cache:                     mockCache,
			CacheTTL:                  10 * time.Second,
			LastCacheInvalidationTime: time.Now().Add(-time.Hour),
			ConcurrencyLimit:          10,
			Planner:                   planner.New(&planner.Config{}),
			EdgeStrategies: map[string]EdgeStrategy{
				DefaultStrategyName:   strategy,
				WeightTwoStrategyName: strategy,
				RecursiveStrategyName: strategy,
			},
		})

		req, reqErr := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:maria"),
		})
		require.NoError(t, reqErr)

		node, ok := mg.GetNodeByID("group#member")
		require.True(t, ok)
		recursiveEdge, canApply := mg.CanApplyRecursion(node, "user", true)
		require.True(t, canApply)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, _ = resolver.ResolveRecursive(ctx, req, recursiveEdge, &sync.Map{}, false)
		goroutineDone.Wait() // wait for the recursive goroutine to run past the cache-write point
		ctrl.Finish()        // now validate Times(0)
	})
}

func TestResolveIntersection(t *testing.T) {
	t.Run("returns_true_when_all_edges_true", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define editor: [user]
    define viewer: owner and editor
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(&openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:1", "editor", "user:maria"),
		}, nil).Times(1)
		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(&openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:1", "owner", "user:maria"),
		}, nil).Times(1)

		node, ok := mg.GetNodeByID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ResolveIntersection(context.Background(), req, node)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_false_when_any_edge_false", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define editor: [user]
    define viewer: owner and editor
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(&openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:1", "editor", "user:maria"),
		}, nil).Times(1)
		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(nil, storage.ErrNotFound).Times(1)

		node, ok := mg.GetNodeByID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ResolveIntersection(context.Background(), req, node)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("returns_error_when_edge_resolution_fails", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define editor: [user]
    define viewer: owner and editor
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		expectedErr := errors.New("database error")

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(nil, expectedErr).MaxTimes(2)

		node, ok := mg.GetNodeByID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ResolveIntersection(context.Background(), req, node)
		require.Error(t, err)
		require.ErrorIs(t, err, expectedErr)
		require.False(t, res.GetAllowed())
	})

	t.Run("handles_context_cancellation", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define editor: [user]
    define viewer: owner and editor
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		node, ok := mg.GetNodeByID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ResolveIntersection(ctx, req, node)
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, res)
	})

	t.Run("wildcard", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1
           type user
           type group
             relations
               define member: [user:*] and admin
               define admin: [user:*]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)
		// First edge returns true - should short circuit
		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, _ string, filter storage.ReadUsersetTuplesFilter, _ storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
				if filter.Relation == "member" {
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("group:1", "member", "user:*")}}), nil
				}
				if filter.Relation == "admin" {
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("group:1", "admin", "user:*")}}), nil
				}
				return nil, storage.ErrNotFound
			}).MaxTimes(2)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:*"),
		})
		require.NoError(t, err)

		node, ok := mg.GetNodeByID("group#member")
		require.True(t, ok)

		res, err := resolver.ResolveIntersection(context.Background(), req, node)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("partial_wildcard", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1
           type user
           type group
             relations
               define member: [user:*] and admin
               define admin: [user]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:*"),
		})
		require.NoError(t, err)

		node, ok := mg.GetNodeByID("group#member")
		require.True(t, ok)

		res, err := resolver.ResolveIntersection(context.Background(), req, node)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("no_wildcard", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1
           type user
           type group
             relations
               define member: [user] and admin
               define admin: [user]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:1", "member", "user:*"),
		})
		require.NoError(t, err)

		node, ok := mg.GetNodeByID("group#member")
		require.True(t, ok)

		res, err := resolver.ResolveIntersection(context.Background(), req, node)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("groups_weight_one_edges_alongside_higher_weight_edge", func(t *testing.T) {
		// The intersection has weight 2 for user: owner and editor (weight-1) are grouped into
		// one group LogicalEdge, while member from parent (weight-2) stays a separate single LogicalEdge.
		model := testutils.MustTransformDSLToProtoWithID(`
			model
			  schema 1.1
			type user
			type org
			  relations
			    define member: [user]
			type document
			  relations
			    define parent: [org]
			    define owner: [user]
			    define editor: [user]
			    define viewer: owner and editor and member from parent
		`)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		viewerEdges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)
		node := viewerEdges[0].GetTo()
		require.Equal(t, authzGraph.IntersectionOperator, node.GetLabel())

		owner := tuple.NewTupleKey("document:1", "owner", "user:maria")
		editor := tuple.NewTupleKey("document:1", "editor", "user:maria")
		parent := tuple.NewTupleKey("document:1", "parent", "org:1")
		member := tuple.NewTupleKey("org:1", "member", "user:maria")

		tests := []struct {
			name     string
			tuples   []*openfgav1.TupleKey
			expected bool
		}{
			{name: "all_operands_true", tuples: []*openfgav1.TupleKey{owner, editor, parent, member}, expected: true},
			{name: "grouped_owner_false", tuples: []*openfgav1.TupleKey{editor, parent, member}, expected: false},
			{name: "grouped_editor_false", tuples: []*openfgav1.TupleKey{owner, parent, member}, expected: false},
			{name: "single_ttu_false", tuples: []*openfgav1.TupleKey{owner, editor, parent}, expected: false},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				ds := memory.New()
				storeID := ulid.Make().String()
				require.NoError(t, ds.Write(context.Background(), storeID, nil, tt.tuples))

				resolver := New(Config{
					Model:                   mg,
					Datastore:               sqlCapableReader{ds},
					Cache:                   storage.NewNoopCache(),
					Planner:                 newDefaultPlanner(gomock.NewController(t)),
					ConcurrencyLimit:        10,
					SQLOptimizationsEnabled: true,
				})

				req, err := NewRequest(RequestParams{
					StoreID:  storeID,
					Model:    mg,
					TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
				})
				require.NoError(t, err)

				edges, ok := mg.GetEdgesFromNode(node)
				require.True(t, ok)
				logicalEdges := resolver.GatherLogicalEdges(context.Background(), req, node, authzGraph.IntersectionOperator, edges)
				require.Len(t, logicalEdges, 2)
				require.NotNil(t, logicalEdges[0].Node)
				require.Equal(t, authzGraph.IntersectionOperator, logicalEdges[0].Operator)
				require.Len(t, logicalEdges[0].Edges, 2)
				require.Nil(t, logicalEdges[1].Node)

				res, err := resolver.ResolveIntersection(context.Background(), req, node)
				require.NoError(t, err)
				require.Equal(t, tt.expected, res.GetAllowed())
			})
		}
	})

	t.Run("resolves_nested_union_operand_as_group_edge", func(t *testing.T) {
		// (a or b) is a weight-1 union operator node; resolving it produces a group LogicalEdge on the union
		// operator node rather than on a relation node.
		model := testutils.MustTransformDSLToProtoWithID(`
			model
			  schema 1.1
			type user
			type document
			  relations
			    define a: [user]
			    define b: [user]
			    define c: [user]
			    define viewer: (a or b) and c
		`)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		viewerEdges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)
		node := viewerEdges[0].GetTo()
		require.Equal(t, authzGraph.IntersectionOperator, node.GetLabel())

		a := tuple.NewTupleKey("document:1", "a", "user:maria")
		b := tuple.NewTupleKey("document:1", "b", "user:maria")
		c := tuple.NewTupleKey("document:1", "c", "user:maria")

		tests := []struct {
			name     string
			tuples   []*openfgav1.TupleKey
			expected bool
		}{
			{name: "first_union_operand_true", tuples: []*openfgav1.TupleKey{a, c}, expected: true},
			{name: "second_union_operand_true", tuples: []*openfgav1.TupleKey{b, c}, expected: true},
			{name: "union_false", tuples: []*openfgav1.TupleKey{c}, expected: false},
			{name: "union_true_other_operand_false", tuples: []*openfgav1.TupleKey{a, b}, expected: false},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				ds := memory.New()
				storeID := ulid.Make().String()
				require.NoError(t, ds.Write(context.Background(), storeID, nil, tt.tuples))

				// The SQL-capable reader makes (a or b) a group LogicalEdge; the default planner
				// resolves it through DefaultStrategy against ds.
				resolver := New(Config{
					Model:                   mg,
					Datastore:               sqlCapableReader{ds},
					Cache:                   storage.NewNoopCache(),
					Planner:                 newDefaultPlanner(gomock.NewController(t)),
					ConcurrencyLimit:        10,
					SQLOptimizationsEnabled: true,
				})

				req, err := NewRequest(RequestParams{
					StoreID:  storeID,
					Model:    mg,
					TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
				})
				require.NoError(t, err)

				res, err := resolver.ResolveIntersection(context.Background(), req, node)
				require.NoError(t, err)
				require.Equal(t, tt.expected, res.GetAllowed())
			})
		}
	})

	t.Run("returns_error_when_node_has_no_edges", func(t *testing.T) {
		mg, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(`
			model
			  schema 1.1
			type user
			type document
			  relations
			    define owner: [user]
			    define editor: [user]
			    define viewer: owner and editor
		`))
		require.NoError(t, err)

		resolver := New(Config{Model: mg, ConcurrencyLimit: 10})

		req, err := NewRequest(RequestParams{
			StoreID:  ulid.Make().String(),
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		// A terminal type node has no outgoing edges.
		node, ok := mg.GetNodeByID("user")
		require.True(t, ok)

		_, err = resolver.ResolveIntersection(context.Background(), req, node)
		require.ErrorIs(t, err, ErrPanicRequest)
	})

	t.Run("returns_error_when_edge_has_no_path_to_user_type", func(t *testing.T) {
		// The model graph rejects intersections whose operands reach different types, so use a
		// user type that no operand reaches. ResolveCheck returns false before getting here.
		mg, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(`
			model
			  schema 1.1
			type user
			type employee
			type document
			  relations
			    define owner: [user]
			    define editor: [user]
			    define viewer: owner and editor
		`))
		require.NoError(t, err)

		resolver := New(Config{Model: mg, ConcurrencyLimit: 10})

		req, err := NewRequest(RequestParams{
			StoreID:  ulid.Make().String(),
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "employee:maria"),
		})
		require.NoError(t, err)

		viewerEdges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		_, err = resolver.ResolveIntersection(context.Background(), req, viewerEdges[0].GetTo())
		require.ErrorIs(t, err, ErrPanicRequest)
	})
}

func TestResolveExclusion(t *testing.T) {
	t.Run("returns_true_when_base_true_and_subtract_false", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define editor: [user]
    define banned: [user]
    define viewer: editor but not banned
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(func(_ context.Context, _ string, filter storage.ReadUserTupleFilter, _ storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
			if filter.Relation == "editor" {
				return &openfgav1.Tuple{Key: tuple.NewTupleKey("document:1", "editor", "user:maria")}, nil
			}
			return nil, storage.ErrNotFound
		}).Times(2)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ResolveExclusion(context.Background(), req, edges[0].GetTo())
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_false_when_base_false", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define editor: [user]
    define banned: [user]
    define viewer: editor but not banned
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(nil, storage.ErrNotFound).MaxTimes(2)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ResolveExclusion(context.Background(), req, edges[0].GetTo())
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("returns_false_when_base_true_and_subtract_true", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define editor: [user]
    define banned: [user]
    define viewer: editor but not banned
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(func(_ context.Context, _ string, filter storage.ReadUserTupleFilter, _ storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
			if filter.Relation == "editor" {
				return &openfgav1.Tuple{Key: tuple.NewTupleKey("document:1", "editor", "user:maria")}, nil
			}
			return &openfgav1.Tuple{Key: tuple.NewTupleKey("document:1", "banned", "user:maria")}, nil
		}).MaxTimes(2)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ResolveExclusion(context.Background(), req, edges[0].GetTo())
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("returns_error_when_base_edge_fails", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define editor: [user]
    define banned: [user]
    define viewer: editor but not banned
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		expectedErr := errors.New("database error")
		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(func(_ context.Context, _ string, filter storage.ReadUserTupleFilter, _ storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
			if filter.Relation == "editor" {
				return nil, expectedErr
			}
			return nil, storage.ErrNotFound
		}).Times(2)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ResolveExclusion(context.Background(), req, edges[0].GetTo())
		require.Error(t, err)
		require.ErrorIs(t, err, expectedErr)
		require.Nil(t, res)
	})

	t.Run("returns_error_when_subtract_edge_fails", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define editor: [user]
    define banned: [user]
    define viewer: editor but not banned
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		expectedErr := errors.New("database error")
		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(func(_ context.Context, _ string, filter storage.ReadUserTupleFilter, _ storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
			if filter.Relation == "banned" {
				return nil, expectedErr
			}
			return &openfgav1.Tuple{Key: tuple.NewTupleKey("document:1", "banned", "user:maria")}, nil
		}).MaxTimes(2)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ResolveExclusion(context.Background(), req, edges[0].GetTo())
		require.Error(t, err)
		require.ErrorIs(t, err, expectedErr)
		require.Nil(t, res)
	})

	t.Run("handles_context_cancellation", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define editor: [user]
    define banned: [user]
    define viewer: editor but not banned
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ResolveExclusion(ctx, req, edges[0].GetTo())
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, res)
	})

	t.Run("skips_subtract_edge_when_no_weight_for_user_type", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type usergroup
  type document
   relations
    define editor: [user]
    define banned: [usergroup]
    define viewer: editor but not banned
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(&openfgav1.Tuple{Key: tuple.NewTupleKey("document:1", "editor", "user:maria")}, nil).Times(1)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ResolveExclusion(context.Background(), req, edges[0].GetTo())
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_base_result_when_subtract_has_no_path", func(t *testing.T) {
		// banned has no path for type user, so only the base edge is resolved and its
		// result (or error) is the result of the exclusion.
		dbErr := errors.New("database error")
		tests := []struct {
			name        string
			readErr     error
			expected    bool
			expectedErr error
		}{
			{
				name:     "base_false",
				readErr:  storage.ErrNotFound,
				expected: false,
			},
			{
				name:        "base_error",
				readErr:     dbErr,
				expectedErr: dbErr,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				defer ctrl.Finish()

				storeID := ulid.Make().String()
				mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
				mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

				model := testutils.MustTransformDSLToProtoWithID(`
					model
					  schema 1.1
					type user
					type usergroup
					type document
					  relations
					    define editor: [user]
					    define banned: [usergroup]
					    define viewer: editor but not banned`)

				mg, err := modelgraph.New(model)
				require.NoError(t, err)

				resolver := New(Config{
					Model:            mg,
					Datastore:        mockDatastore,
					Cache:            storage.NewNoopCache(),
					ConcurrencyLimit: 10,
				})

				req, err := NewRequest(RequestParams{
					StoreID:  storeID,
					Model:    mg,
					TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
				})
				require.NoError(t, err)

				// Only the base (editor) edge is read; banned is pruned.
				mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
					DoAndReturn(func(_ context.Context, _ string, filter storage.ReadUserTupleFilter, _ storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
						require.Equal(t, "editor", filter.Relation)
						return nil, tt.readErr
					}).Times(1)

				edges, ok := mg.GetEdgesFromNodeID("document#viewer")
				require.True(t, ok)

				res, err := resolver.ResolveExclusion(context.Background(), req, edges[0].GetTo())
				if tt.expectedErr != nil {
					require.ErrorIs(t, err, tt.expectedErr)
					require.Nil(t, res)
					return
				}
				require.NoError(t, err)
				require.Equal(t, tt.expected, res.GetAllowed())
			})
		}
	})

	t.Run("weight_one_base_and_subtract_resolve_as_one_group_exclusion", func(t *testing.T) {
		// Both edges are weight-1 and SQL optimizations are available, so they are grouped on the
		// exclusion node and the planned group strategy's Exclusion result (or error) is returned unchanged.
		strategyErr := errors.New("strategy error")
		tests := []struct {
			name        string
			res         *Response
			err         error
			expectedErr error
		}{
			{name: "allowed", res: &Response{Allowed: true}},
			{name: "denied", res: &Response{Allowed: false}},
			{name: "error", err: strategyErr, expectedErr: strategyErr},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				defer ctrl.Finish()

				model := testutils.MustTransformDSLToProtoWithID(`
					model
					  schema 1.1
					type user
					type document
					  relations
					    define editor: [user]
					    define banned: [user]
					    define viewer: editor but not banned`)

				mg, err := modelgraph.New(model)
				require.NoError(t, err)

				edges, ok := mg.GetEdgesFromNodeID("document#viewer")
				require.True(t, ok)
				exclusionNode := edges[0].GetTo()

				exclusionEdges, ok := mg.GetEdgesFromNode(exclusionNode)
				require.True(t, ok)

				mockGroupStrategy := NewMockGroupStrategy(ctrl)
				mockGroupStrategy.EXPECT().
					ExecuteOperator(gomock.Any(), gomock.Any(), &LogicalEdge{Node: exclusionNode, Operator: authzGraph.ExclusionOperator, Edges: exclusionEdges}).
					Return(tt.res, tt.err).Times(1)

				// The group strategies are only planned with SQL optimizations on; the planner
				// picks the default plan so the mocked strategy is the one called.
				mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
				mockDatastore.EXPECT().Resolver(gomock.Any()).Return(&fakeResolver{}).AnyTimes()

				mockSelector := mocks.NewMockSelector(ctrl)
				mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).Times(1)
				mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()
				mockPlanner := mocks.NewMockManager(ctrl)
				mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).Times(1)

				resolver := New(Config{
					Model:                   mg,
					Datastore:               mockDatastore,
					Cache:                   storage.NewNoopCache(),
					Planner:                 mockPlanner,
					ConcurrencyLimit:        10,
					GroupStrategies:         map[string]GroupStrategy{DefaultStrategyName: mockGroupStrategy},
					SQLOptimizationsEnabled: true,
				})

				req, err := NewRequest(RequestParams{
					StoreID:  ulid.Make().String(),
					Model:    mg,
					TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
				})
				require.NoError(t, err)

				res, err := resolver.ResolveExclusion(context.Background(), req, exclusionNode)
				if tt.expectedErr != nil {
					require.ErrorIs(t, err, tt.expectedErr)
					require.Nil(t, res)
					return
				}
				require.NoError(t, err)
				require.Equal(t, tt.res.GetAllowed(), res.GetAllowed())
			})
		}
	})

	t.Run("weight_one_base_and_subtract_without_sql_optimizations_skip_group_strategies", func(t *testing.T) {
		// With SQL optimizations off, base and subtract are resolved as two single edges and
		// neither the planner nor any GroupStrategy is consulted, even though both are weight-1.
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		mg, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(`
			model
			  schema 1.1
			type user
			type document
			  relations
			    define editor: [user]
			    define banned: [user]
			    define viewer: editor but not banned`))
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)
		exclusionNode := edges[0].GetTo()

		ds := memory.New()
		storeID := ulid.Make().String()
		require.NoError(t, ds.Write(context.Background(), storeID, nil, []*openfgav1.TupleKey{
			tuple.NewTupleKey("document:1", "editor", "user:maria"),
		}))

		resolver := New(Config{
			Model:            mg,
			Datastore:        sqlCapableReader{ds},
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
			// No expectations: neither may be consulted.
			Planner:         mocks.NewMockManager(ctrl),
			GroupStrategies: map[string]GroupStrategy{DefaultStrategyName: NewMockGroupStrategy(ctrl), SQLStrategyName: NewMockGroupStrategy(ctrl)},
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		res, err := resolver.ResolveExclusion(context.Background(), req, exclusionNode)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_error_when_wildcard_request", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define editor: [user:*]
    define banned: [user]
    define viewer: editor but not banned
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:*"),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ResolveRewrite(context.Background(), req, edges[0].GetTo(), nil)
		require.Error(t, err)
		require.ErrorIs(t, err, ErrWildcardInvalidRequest)
		require.Nil(t, res)
	})

	// Exclusion expects one base and one subtract edge in order. Branch weights decide how edges
	// are grouped and ordered, so verify that weight does not change which branch is base and
	// which is subtract.
	t.Run("preserves_base_and_subtract_roles_regardless_of_branch_weight", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		// document#viewer is an exclusion with weight-2 base and weight-1 subtract
		model := testutils.MustTransformDSLToProtoWithID(`
			model
				schema 1.1
			type user
			type team
				relations
					define member: [user]
			type document
				relations
					define banned: [user]
					define viewer: [team#member] but not banned
		`)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		// Force base (a Userset) to allow, ignoring tuples, so that we can compare base vs. subtract.
		mockStrategy := NewMockEdgeStrategy(ctrl)
		mockStrategy.EXPECT().Userset(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(&Response{Allowed: true}, nil).AnyTimes()

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          planner.New(&planner.Config{}),
			ConcurrencyLimit: 10,
			// Register the mockStrategy under every userset strategy name so the planner's pick doesn't matter.
			EdgeStrategies: map[string]EdgeStrategy{
				DefaultStrategyName:   mockStrategy,
				WeightTwoStrategyName: mockStrategy,
			},
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		// Empty iterator: mockStrategy ignores it; needed only to reach the strategy call.
		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			Return(storage.NewStaticTupleIterator(nil), nil).AnyTimes()
		// The user is not banned.
		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			Return(nil, storage.ErrNotFound).AnyTimes()

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ResolveExclusion(context.Background(), req, edges[0].GetTo())
		require.NoError(t, err)
		// Base (weight-2) was allowed and subtract (weight-1) was false: result should be true
		// if edges are ordered properly.
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_true_when_subtract_cannot_apply_to_user_type", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		// document#viewer is an exclusion with weight-2 base and weight-0 subtract for type user
		model := testutils.MustTransformDSLToProtoWithID(`
			model
				schema 1.1
			type user
			type employee
			type team
				relations
					define member: [user]
			type document
				relations
					define banned: [employee]
					define viewer: [team#member] but not banned
		`)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		// Force base (a Userset) to allow, ignoring tuples, so that we can compare base vs. subtract.
		mockStrategy := NewMockEdgeStrategy(ctrl)
		mockStrategy.EXPECT().Userset(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(&Response{Allowed: true}, nil).AnyTimes()

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          planner.New(&planner.Config{}),
			ConcurrencyLimit: 10,
			// Register the mockStrategy under every userset strategy name so the planner's pick doesn't matter.
			EdgeStrategies: map[string]EdgeStrategy{
				DefaultStrategyName:   mockStrategy,
				WeightTwoStrategyName: mockStrategy,
			},
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		// Empty iterator: mockStrategy ignores it; needed only to reach the strategy call.
		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			Return(storage.NewStaticTupleIterator(nil), nil).AnyTimes()
		// No ReadUserTuple call since subtract should be pruned.

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ResolveExclusion(context.Background(), req, edges[0].GetTo())
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_true_when_base_resolves_before_subtract", func(t *testing.T) {
		// Base and subtract resolve concurrently. When subtract finishes first, a true base returns
		// via the no-subtract short-circuit; this pins the opposite order, where the base result is
		// received while subtract is still pending and both channels must be drained.
		synctest.Test(t, func(t *testing.T) {
			ctrl := gomock.NewController(t)

			storeID := ulid.Make().String()
			mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
			mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

			// weight-2 base and weight-1 subtract, so they are resolved as two separate single LogicalEdges.
			model := testutils.MustTransformDSLToProtoWithID(`
				model
					schema 1.1
				type user
				type team
					relations
						define member: [user]
				type document
					relations
						define banned: [user]
						define viewer: [team#member] but not banned
			`)

			mg, err := modelgraph.New(model)
			require.NoError(t, err)

			baseDone := make(chan struct{})
			mockStrategy := NewMockEdgeStrategy(ctrl)
			mockStrategy.EXPECT().Userset(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(context.Context, *Request, *authzGraph.WeightedAuthorizationModelEdge, storage.TupleKeyIterator, *sync.Map) (*Response, error) {
					close(baseDone)
					return &Response{Allowed: true}, nil
				}).Times(1)

			resolver := New(Config{
				Model:            mg,
				Datastore:        mockDatastore,
				Cache:            storage.NewNoopCache(),
				Planner:          planner.New(&planner.Config{}),
				ConcurrencyLimit: 10,
				EdgeStrategies: map[string]EdgeStrategy{
					DefaultStrategyName:   mockStrategy,
					WeightTwoStrategyName: mockStrategy,
				},
			})

			req, err := NewRequest(RequestParams{
				StoreID:  storeID,
				Model:    mg,
				TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
			})
			require.NoError(t, err)

			mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
				Return(storage.NewStaticTupleIterator(nil), nil).Times(1)
			// The user is not banned, but only answer once base has resolved and every other goroutine
			// is blocked: synctest advances the fake clock only then, i.e. once the base result has been
			// received and ResolveExclusionEdges is waiting on subtract.
			mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
				DoAndReturn(func(context.Context, string, storage.ReadUserTupleFilter, storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
					<-baseDone
					time.Sleep(time.Second)
					return nil, storage.ErrNotFound
				}).Times(1)

			edges, ok := mg.GetEdgesFromNodeID("document#viewer")
			require.True(t, ok)

			res, err := resolver.ResolveExclusion(context.Background(), req, edges[0].GetTo())
			require.NoError(t, err)
			require.True(t, res.GetAllowed())
		})
	})

	t.Run("returns_error_when_node_is_not_exclusion", func(t *testing.T) {
		mg, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(`
			model
			  schema 1.1
			type user
			type document
			  relations
			    define editor: [user]
			    define banned: [user]
			    define viewer: editor but not banned
		`))
		require.NoError(t, err)

		resolver := New(Config{Model: mg, ConcurrencyLimit: 10})

		req, err := NewRequest(RequestParams{
			StoreID:  ulid.Make().String(),
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		// The relation node has a single rewrite edge to the exclusion operator, not base and subtract.
		node, ok := mg.GetNodeByID("document#viewer")
		require.True(t, ok)

		_, err = resolver.ResolveExclusion(context.Background(), req, node)
		require.ErrorIs(t, err, ErrPanicRequest)
	})

	t.Run("returns_error_when_base_has_no_path_to_user_type", func(t *testing.T) {
		// Only subtract reaches employee. ResolveCheck returns false before getting here.
		mg, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(`
			model
			  schema 1.1
			type user
			type employee
			type document
			  relations
			    define editor: [user]
			    define banned: [employee]
			    define viewer: editor but not banned
		`))
		require.NoError(t, err)

		resolver := New(Config{Model: mg, ConcurrencyLimit: 10})

		req, err := NewRequest(RequestParams{
			StoreID:  ulid.Make().String(),
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "employee:maria"),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		_, err = resolver.ResolveExclusion(context.Background(), req, edges[0].GetTo())
		require.ErrorIs(t, err, ErrPanicRequest)
	})
}

func TestResolveCheckUsersetRequest(t *testing.T) {
	t.Run("returns_true_when_related_object_relation_has_permission", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define viewer: [document#owner]
 `)
		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedTuple := &openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
		}

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			storage.ReadUserTupleFilter{
				Object:   expectedTuple.GetKey().GetObject(),
				Relation: expectedTuple.GetKey().GetRelation(),
				User:     expectedTuple.GetKey().GetUser(),
			},
			gomock.Any(),
		).Return(expectedTuple, nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_false_when_condition_not_met", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define viewer: [document#owner with tag]
	condition tag(tag: string) {
	                 tag == "valid"
	               }
 `)
		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedTuple := &openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
		}

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			storage.ReadUserTupleFilter{
				Object:   expectedTuple.GetKey().GetObject(),
				Relation: expectedTuple.GetKey().GetRelation(),
				User:     expectedTuple.GetKey().GetUser(),
			},
			gomock.Any(),
		).Return(expectedTuple, nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("returns_true_when_union_object_relation_has_permission", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		model := testutils.MustTransformDSLToProtoWithID(`
			   model
			    schema 1.1
			   type user
			   type document
			    relations
			     define owner: [user]
			     define viewer: [document#owner] or member
				 define member: [user, document#owner]

			  `)
		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedTuple := &openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:1", "member", "document:2#owner"),
		}

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			MaxTimes(2). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
				// Manually check the relation and return the right data
				switch filter.Relation {
				case "member":
					return expectedTuple, nil
				default:
					return nil, storage.ErrNotFound
				}
			})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_true_when_partial_union_object_relation_has_permission", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		model := testutils.MustTransformDSLToProtoWithID(`
		   model
		    schema 1.1
		   type user
		   type document
		    relations
		     define owner: [user]
		     define viewer: [document#owner] or member or reviewer
			 define member: [user]
			 define reviewer: [user]

		  `)
		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedTuple := &openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
		}

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			storage.ReadUserTupleFilter{
				Object:   expectedTuple.GetKey().GetObject(),
				Relation: expectedTuple.GetKey().GetRelation(),
				User:     expectedTuple.GetKey().GetUser(),
			},
			gomock.Any(),
		).Return(expectedTuple, nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_true_when_intersection_object_relation_has_permission", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		model := testutils.MustTransformDSLToProtoWithID(`
		   model
		    schema 1.1
		   type user
		   type document
		    relations
		     define owner: [user]
		     define viewer: [document#owner] and member
			 define member: [user, document#owner]

		  `)
		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedTuple := &openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
		}
		expected2Tuple := &openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:1", "member", "document:2#owner"),
		}

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			MaxTimes(2). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
				// Manually check the relation and return the right data
				switch filter.Relation {
				case "viewer":
					return expectedTuple, nil
				case "member":
					return expected2Tuple, nil
				default:
					return nil, storage.ErrNotFound
				}
			})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_true_when_exclusion_object_relation_has_permission", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		model := testutils.MustTransformDSLToProtoWithID(`
		   model
		    schema 1.1
		   type user
		   type document
		    relations
		     define owner: [user]
		     define viewer: [document#owner] but not member
			 define member: [user, document#owner]

		  `)
		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedTuple := &openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
		}

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			MaxTimes(2). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
				// Manually check the relation and return the right data
				switch filter.Relation {
				case "viewer":
					return expectedTuple, nil
				default:
					return nil, storage.ErrNotFound
				}
			})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_error_when_exclusion_base_has_permission", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		model := testutils.MustTransformDSLToProtoWithID(`
		   model
		    schema 1.1
		   type user
		   type document
		    relations
		     define owner: [user]
		     define viewer: [document#owner] but not member
			 define member: [user]

		  `)
		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		_, err = resolver.ResolveCheck(context.Background(), req)
		require.Error(t, err)
		require.Equal(t, ErrUsersetInvalidRequest, err)
	})

	t.Run("returns_false_when_no_path_leads_to_permission", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		model := testutils.MustTransformDSLToProtoWithID(`
		   model
		    schema 1.1
		   type user
		   type document
		    relations
		     define owner: [user]
		     define viewer: owner but not member
			 define member: [user]

		  `)
		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("returns_true_when_weight2_for_userset_has_permission", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		model := testutils.MustTransformDSLToProtoWithID(`
		   model
		    schema 1.1
		   type user
		   type document
		    relations
		     define owner: [user]
		     define viewer: [document#owner] or reviewer
			 define reviewer: [user]
			 define member: [user, document#viewer]

		  `)
		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedTuple := &openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:1", "member", "document:2#owner"),
		}

		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			storage.ReadUsersetTuplesFilter{
				Object:   "document:1",
				Relation: "member",
				AllowedUserTypeRestrictions: []*openfgav1.RelationReference{{
					Type:               "document",
					RelationOrWildcard: &openfgav1.RelationReference_Relation{Relation: "viewer"},
				}},
				Conditions: []string{authzGraph.NoCond},
			},
			gomock.Any(),
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "member", "document:3#viewer")}}), nil).Times(1)

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			storage.ReadUserTupleFilter{
				Object:   "document:3",
				Relation: "viewer",
				User:     "document:2#owner",
			},
			gomock.Any(),
		).Return(expectedTuple, nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "member", "document:2#owner"),
		})
		require.NoError(t, err)

		// mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_true_when_weight3_for_logicaluserset_has_permission", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		model := testutils.MustTransformDSLToProtoWithID(`
		   model
		    schema 1.1
		   type user
		   type document
		    relations
		     define owner: [user]
		     define viewer: [user, document#owner, document#principal] or reviewer
			 define reviewer: [user]
			 define principal: [user, document#owner]
			 define member: [user, document#viewer]

		  `)
		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedTuple := &openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:4", "principal", "document:2#owner"),
		}

		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			MaxTimes(2). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUsersetTuplesFilter, opts storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
				// Manually check the relation and return the right data
				switch filter.Object {
				case "document:1":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "member", "document:3#viewer")}}), nil
				case "document:3":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:3", "viewer", "document:4#principal")}}), nil
				default:
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
				}
			})

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			MaxTimes(2). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
				// Manually check the relation and return the right data
				switch filter.Object {
				case "document:4":
					// Check the relation and return the right data
					if filter.Relation == "principal" {
						return expectedTuple, nil
					}
					return nil, storage.ErrNotFound
				default:
					return nil, storage.ErrNotFound
				}
			})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "member", "document:2#owner"),
		})
		require.NoError(t, err)

		// mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_true_when_recursive_userset_has_permission", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		model := testutils.MustTransformDSLToProtoWithID(`
		   model
		    schema 1.1
		   type user
		   type document
		    relations
		     define owner: [user]
		     define viewer: [user, document#owner, document#viewer] or reviewer
			 define reviewer: [user]
		  `)
		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedTuple := &openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:2", "viewer", "document:2#owner"),
		}

		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUsersetTuplesFilter, opts storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
				// Manually check the relation and return the right data
				switch filter.Object {
				case "document:1":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "viewer", "document:3#viewer")}}), nil
				case "document:3":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:3", "viewer", "document:2#viewer")}}), nil
				default:
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
				}
			})

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
				// Manually check the relation and return the right data
				switch filter.Object {
				case "document:2":
					return expectedTuple, nil
				default:
					return nil, storage.ErrNotFound
				}
			})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
		})
		require.NoError(t, err)

		// mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
	t.Run("returns_false_when_recursiveCycle_userset_without_permission", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		model := testutils.MustTransformDSLToProtoWithID(`
		   model
		    schema 1.1
		   type user
		   type document
		    relations
		     define owner: [user]
		     define viewer: [user, document#owner, document#viewer] or reviewer
			 define reviewer: [user]
		  `)
		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			MaxTimes(2). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUsersetTuplesFilter, opts storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
				// Manually check the relation and return the right data
				switch filter.Object {
				case "document:1":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "viewer", "document:3#viewer")}}), nil
				case "document:3":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:3", "viewer", "document:1#viewer")}}), nil
				default:
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
				}
			})

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
				// Manually check the relation and return the right data
				return nil, storage.ErrNotFound
			})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
		})
		require.NoError(t, err)

		// mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})
	t.Run("returns_true_when_tuplecycle_userset_has_permission", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		model := testutils.MustTransformDSLToProtoWithID(`
		   model
		    schema 1.1
		   type user
		   type document
		    relations
		     define owner: [user]
		     define viewer: [user, document#owner, document#member] or reviewer
			 define member: [user, document#viewer]
			 define reviewer: [user]
		  `)
		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedTuple := &openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:3", "viewer", "document:2#owner"),
		}

		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUsersetTuplesFilter, opts storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
				// Manually check the relation and return the right data
				switch filter.Object {
				case "document:1":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "viewer", "document:2#member")}}), nil
				case "document:2":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:2", "member", "document:3#viewer")}}), nil
				default:
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
				}
			})

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
				// Manually check the relation and return the right data
				switch filter.Object {
				case "document:3":
					return expectedTuple, nil
				default:
					return nil, storage.ErrNotFound
				}
			})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
		})
		require.NoError(t, err)

		// mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
}

func TestIsCached(t *testing.T) {
	t.Run("returns_false_when_higher_consistency_requested", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		mockCache := mocks.NewMockInMemoryCache[any](ctrl)

		resolver := &Resolver{
			cache:                     mockCache,
			lastCacheInvalidationTime: time.Now().Add(-time.Hour),
		}

		res, ok := resolver.isCached(context.Background(), openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY, testKey)
		require.False(t, ok)
		require.Nil(t, res)
	})

	t.Run("returns_true_when_last_cache_invalidation_time_is_zero_and_entry_exists", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		mockCache := mocks.NewMockInMemoryCache[any](ctrl)

		expectedResponse := &Response{Allowed: true}
		cacheEntry := &ResponseCacheEntry{
			Res:          expectedResponse,
			LastModified: time.Now(),
		}
		mockCache.EXPECT().Get(testKey).Return(cacheEntry).Times(1)

		resolver := &Resolver{
			cache:                     mockCache,
			lastCacheInvalidationTime: time.Time{},
		}

		res, ok := resolver.isCached(context.Background(), openfgav1.ConsistencyPreference_MINIMIZE_LATENCY, testKey)
		require.True(t, ok)
		require.Equal(t, expectedResponse, res)
	})

	t.Run("returns_false_when_last_cache_invalidation_time_is_zero_and_no_entry", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		mockCache := mocks.NewMockInMemoryCache[any](ctrl)
		mockCache.EXPECT().Get(testKey).Return(nil).Times(1)

		resolver := &Resolver{
			cache:                     mockCache,
			lastCacheInvalidationTime: time.Time{},
		}

		res, ok := resolver.isCached(context.Background(), openfgav1.ConsistencyPreference_MINIMIZE_LATENCY, testKey)
		require.False(t, ok)
		require.Nil(t, res)
	})

	t.Run("returns_false_when_cache_entry_not_found", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		mockCache := mocks.NewMockInMemoryCache[any](ctrl)
		mockCache.EXPECT().Get(testKey).Return(nil).Times(1)

		resolver := &Resolver{
			cache:                     mockCache,
			lastCacheInvalidationTime: time.Now().Add(-time.Hour),
		}

		res, ok := resolver.isCached(context.Background(), openfgav1.ConsistencyPreference_MINIMIZE_LATENCY, testKey)
		require.False(t, ok)
		require.Nil(t, res)
	})

	t.Run("returns_false_when_cache_entry_wrong_type", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		mockCache := mocks.NewMockInMemoryCache[any](ctrl)
		mockCache.EXPECT().Get(testKey).Return("wrong-type").Times(1)

		resolver := &Resolver{
			cache:                     mockCache,
			lastCacheInvalidationTime: time.Now().Add(-time.Hour),
		}

		res, ok := resolver.isCached(context.Background(), openfgav1.ConsistencyPreference_MINIMIZE_LATENCY, testKey)
		require.False(t, ok)
		require.Nil(t, res)
	})

	t.Run("returns_false_when_cache_entry_older_than_invalidation_time", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		mockCache := mocks.NewMockInMemoryCache[any](ctrl)

		invalidationTime := time.Now()
		cacheEntry := &ResponseCacheEntry{
			Res:          &Response{Allowed: true},
			LastModified: invalidationTime.Add(-time.Hour),
		}

		mockCache.EXPECT().Get(testKey).Return(cacheEntry).Times(1)

		resolver := &Resolver{
			cache:                     mockCache,
			lastCacheInvalidationTime: invalidationTime,
		}

		res, ok := resolver.isCached(context.Background(), openfgav1.ConsistencyPreference_MINIMIZE_LATENCY, testKey)
		require.False(t, ok)
		require.Nil(t, res)
	})

	t.Run("returns_true_when_valid_cache_entry_found", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		mockCache := mocks.NewMockInMemoryCache[any](ctrl)

		invalidationTime := time.Now().Add(-time.Hour)
		expectedResponse := &Response{Allowed: true}
		cacheEntry := &ResponseCacheEntry{
			Res:          expectedResponse,
			LastModified: time.Now(),
		}

		mockCache.EXPECT().Get(testKey).Return(cacheEntry).Times(1)

		resolver := &Resolver{
			cache:                     mockCache,
			lastCacheInvalidationTime: invalidationTime,
		}

		res, ok := resolver.isCached(context.Background(), openfgav1.ConsistencyPreference_MINIMIZE_LATENCY, testKey)
		require.True(t, ok)
		require.Equal(t, expectedResponse, res)
	})

	t.Run("returns_true_when_cache_modified_exactly_at_invalidation_time", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		mockCache := mocks.NewMockInMemoryCache[any](ctrl)

		invalidationTime := time.Now()
		expectedResponse := &Response{Allowed: false}
		cacheEntry := &ResponseCacheEntry{
			Res:          expectedResponse,
			LastModified: invalidationTime.Add(time.Nanosecond),
		}

		mockCache.EXPECT().Get(testKey).Return(cacheEntry).Times(1)

		resolver := &Resolver{
			cache:                     mockCache,
			lastCacheInvalidationTime: invalidationTime,
		}

		res, ok := resolver.isCached(context.Background(), openfgav1.ConsistencyPreference_MINIMIZE_LATENCY, testKey)
		require.True(t, ok)
		require.Equal(t, expectedResponse, res)
	})

	t.Run("respects_unspecified_consistency_preference", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		mockCache := mocks.NewMockInMemoryCache[any](ctrl)

		expectedResponse := &Response{Allowed: true}
		cacheEntry := &ResponseCacheEntry{
			Res:          expectedResponse,
			LastModified: time.Now(),
		}

		mockCache.EXPECT().Get(testKey).Return(cacheEntry).Times(1)

		resolver := &Resolver{
			cache:                     mockCache,
			lastCacheInvalidationTime: time.Now().Add(-time.Hour),
		}

		res, ok := resolver.isCached(context.Background(), openfgav1.ConsistencyPreference_UNSPECIFIED, testKey)
		require.True(t, ok)
		require.Equal(t, expectedResponse, res)
	})
}

func TestSpecificType(t *testing.T) {
	t.Run("returns_true_when_direct_tuple_exists", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
           model
             schema 1.1
           type user
           type document
             relations
               define viewer: [user]
       `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedTuple := &openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		}

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			storage.ReadUserTupleFilter{
				Object:   expectedTuple.GetKey().GetObject(),
				Relation: expectedTuple.GetKey().GetRelation(),
				User:     expectedTuple.GetKey().GetUser(),
			},
			gomock.Any(),
		).Return(expectedTuple, nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificType(context.Background(), req, edges[0])
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_false_when_tuple_not_found", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
	               model
	                 schema 1.1
	               type user
	               type document
	                 relations
	                   define viewer: [user]
	           `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			storage.ReadUserTupleFilter{
				Object:   "document:1",
				Relation: "viewer",
				User:     "user:maria",
			},
			gomock.Any(),
		).Return(nil, storage.ErrNotFound).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificType(context.Background(), req, edges[0])
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("returns_error_when_datastore_fails", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
	               model
	                 schema 1.1
	               type user
	               type document
	                 relations
	                   define viewer: [user]
	           `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedErr := errors.New("database error")
		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(nil, expectedErr).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificType(context.Background(), req, edges[0])
		require.Error(t, err)
		require.ErrorIs(t, err, expectedErr)
		require.Nil(t, res)
	})

	t.Run("respects_consistency_preference", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
	               model
	                 schema 1.1
	               type user
	               type document
	                 relations
	                   define viewer: [user]
	           `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedTuple := &openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		}

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			storage.ReadUserTupleFilter{
				Object:   expectedTuple.GetKey().GetObject(),
				Relation: expectedTuple.GetKey().GetRelation(),
				User:     expectedTuple.GetKey().GetUser(),
			},
			storage.ReadUserTupleOptions{
				Consistency: storage.ConsistencyOptions{
					Preference: openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY,
				},
			},
		).Return(expectedTuple, nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:     storeID,
			Model:       mg,
			TupleKey:    tuple.NewTupleKey("document:1", "viewer", "user:maria"),
			Consistency: openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY,
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificType(context.Background(), req, edges[0])
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("handles_context_cancellation", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
	               model
	                 schema 1.1
	               type user
	               type document
	                 relations
	                   define viewer: [user]
	           `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(nil, context.Canceled).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificType(ctx, req, edges[0])
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, res)
	})

	t.Run("returns_false_when_condition_not_met", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
	               model
	                 schema 1.1
	               type user
	               type document
	                 relations
	                   define viewer: [user with non_expired]

	               condition non_expired(current_time: timestamp, expiration: timestamp) {
	                 current_time < expiration
	               }
	           `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expiredTime := time.Now().Add(-24 * time.Hour)
		expectedTuple := tuple.NewTupleKeyWithCondition(
			"document:1",
			"viewer",
			"user:maria",
			"non_expired",
			testutils.MustNewStruct(t, map[string]interface{}{"expiration": expiredTime.Format(time.RFC3339)}))

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(&openfgav1.Tuple{Key: expectedTuple}, nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
			Context: testutils.MustNewStruct(t, map[string]interface{}{
				"current_time": time.Now().Format(time.RFC3339),
			}),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificType(context.Background(), req, edges[0])
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("returns_true_when_condition_met", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
	               model
	                 schema 1.1
	               type user
	               type document
	                 relations
	                   define viewer: [user with non_expired]

	               condition non_expired(current_time: timestamp, expiration: timestamp) {
	                 current_time < expiration
	               }
	           `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		futureTime := time.Now().Add(24 * time.Hour)

		expectedTuple := tuple.NewTupleKeyWithCondition(
			"document:1",
			"viewer",
			"user:maria",
			"non_expired",
			testutils.MustNewStruct(t, map[string]interface{}{"expiration": futureTime.Format(time.RFC3339)}))

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(&openfgav1.Tuple{Key: expectedTuple}, nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
			Context: testutils.MustNewStruct(t, map[string]interface{}{
				"current_time": time.Now().Format(time.RFC3339),
			}),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificType(context.Background(), req, edges[0])
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_error_when_condition_evaluation_fails", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
	               model
	                 schema 1.1
	               type user
	               type document
	                 relations
	                   define viewer: [user with non_expired]

	               condition non_expired(current_time: timestamp, expiration: timestamp) {
	                 current_time < expiration
	               }
	           `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedTuple := tuple.NewTupleKeyWithCondition(
			"document:1",
			"viewer",
			"user:maria",
			"non_expired",
			testutils.MustNewStruct(t, map[string]interface{}{"expiration": "invalid-timestamp"}))

		mockDatastore.EXPECT().ReadUserTuple(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(&openfgav1.Tuple{Key: expectedTuple}, nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
			Context: testutils.MustNewStruct(t, map[string]interface{}{
				"current_time": time.Now().Format(time.RFC3339),
			}),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificType(context.Background(), req, edges[0])
		require.Error(t, err)
		require.Nil(t, res)
	})

	t.Run("returns_true_when_contextual_tuple_exists", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
 model
  schema 1.1
 type user
 type document
  relations
   define viewer: [user]
`)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		// No database call expected since contextual tuple satisfies the check
		resolver := New(Config{
			Model:     mg,
			Datastore: mockDatastore,
			Cache:     storage.NewNoopCache(),
		})

		contextualTuples := []*openfgav1.TupleKey{
			tuple.NewTupleKey("document:1", "viewer", "user:anne"),
			tuple.NewTupleKey("document:2", "viewer", "user:anne"),
			tuple.NewTupleKey("document:3", "viewer", "user:anne"),
		}

		req, err := NewRequest(RequestParams{
			StoreID:          storeID,
			Model:            mg,
			TupleKey:         tuple.NewTupleKey("document:1", "viewer", "user:anne"),
			ContextualTuples: contextualTuples,
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificType(context.Background(), req, edges[0])
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_false_when_contextual_tuple_condition_not_met", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
 model
  schema 1.1
 type user
 type document
  relations
   define viewer: [user with validTime]
 condition validTime(current_time: timestamp, expiration: timestamp) {
  current_time < expiration
 }
`)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:     mg,
			Datastore: mockDatastore,
			Cache:     storage.NewNoopCache(),
		})

		expiredTime := time.Now().Add(-24 * time.Hour)
		contextualTuples := []*openfgav1.TupleKey{
			tuple.NewTupleKeyWithCondition("document:1", "viewer", "user:anne", "validTime", &structpb.Struct{
				Fields: map[string]*structpb.Value{
					"expiration": structpb.NewStringValue(expiredTime.Format(time.RFC3339)),
				},
			}),
		}

		req, err := NewRequest(RequestParams{
			StoreID:          storeID,
			Model:            mg,
			TupleKey:         tuple.NewTupleKey("document:1", "viewer", "user:anne"),
			ContextualTuples: contextualTuples,
			Context: &structpb.Struct{
				Fields: map[string]*structpb.Value{
					"current_time": structpb.NewStringValue(time.Now().Format(time.RFC3339)),
				},
			},
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificType(context.Background(), req, edges[0])
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})
}

func TestSpecificTypeWildcard(t *testing.T) {
	t.Run("returns_true_when_wildcard_tuple_exists", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define viewer: [user:*]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedTuple := &openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:1", "viewer", "user:*"),
		}

		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			storage.ReadUsersetTuplesFilter{
				Object:                      "document:1",
				Relation:                    "viewer",
				AllowedUserTypeRestrictions: []*openfgav1.RelationReference{modelgraph.WildcardRelationReference("user")},
				Conditions:                  []string{authzGraph.NoCond},
			},
			gomock.Any(),
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{expectedTuple}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeWildcard(context.Background(), req, edges[0])
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_false_when_wildcard_tuple_not_found", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define viewer: [user:*]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			storage.ReadUsersetTuplesFilter{
				Object:                      "document:1",
				Relation:                    "viewer",
				AllowedUserTypeRestrictions: []*openfgav1.RelationReference{modelgraph.WildcardRelationReference("user")},
				Conditions:                  []string{authzGraph.NoCond},
			},
			gomock.Any(),
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeWildcard(context.Background(), req, edges[0])
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("returns_error_when_datastore_fails", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define viewer: [user:*]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedErr := errors.New("database error")
		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(nil, expectedErr).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeWildcard(context.Background(), req, edges[0])
		require.Error(t, err)
		require.ErrorIs(t, err, expectedErr)
		require.Nil(t, res)
	})

	t.Run("respects_consistency_preference", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define viewer: [user:*]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedTuple := &openfgav1.Tuple{
			Key: tuple.NewTupleKey("document:1", "viewer", "user:*"),
		}

		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			gomock.Any(),
			storage.ReadUsersetTuplesOptions{
				Consistency: storage.ConsistencyOptions{
					Preference: openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY,
				},
			},
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{expectedTuple}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:     storeID,
			Model:       mg,
			TupleKey:    tuple.NewTupleKey("document:1", "viewer", "user:maria"),
			Consistency: openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY,
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeWildcard(context.Background(), req, edges[0])
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("handles_context_cancellation", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define viewer: [user:*]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(nil, context.Canceled).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeWildcard(ctx, req, edges[0])
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, res)
	})

	t.Run("returns_false_when_condition_not_met", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define viewer: [user:* with non_expired]

  condition non_expired(current_time: timestamp, expiration: timestamp) {
   current_time < expiration
  }
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expiredTime := time.Now().Add(-24 * time.Hour)

		expectedTuple := tuple.NewTupleKeyWithCondition(
			"document:1",
			"viewer",
			"user:*",
			"non_expired",
			testutils.MustNewStruct(t, map[string]interface{}{"expiration": expiredTime.Format(time.RFC3339)}))

		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			storage.ReadUsersetTuplesFilter{
				Object:                      "document:1",
				Relation:                    "viewer",
				AllowedUserTypeRestrictions: []*openfgav1.RelationReference{modelgraph.WildcardRelationReference("user")},
				Conditions:                  []string{"non_expired"},
			},
			gomock.Any(),
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: expectedTuple}}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
			Context: testutils.MustNewStruct(t, map[string]interface{}{
				"current_time": time.Now().Format(time.RFC3339),
			}),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeWildcard(context.Background(), req, edges[0])
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("returns_true_when_condition_met", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define viewer: [user:* with non_expired]

  condition non_expired(current_time: timestamp, expiration: timestamp) {
   current_time < expiration
  }
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		futureTime := time.Now().Add(24 * time.Hour)
		expectedTuple := &openfgav1.Tuple{
			Key: &openfgav1.TupleKey{
				Object:   "document:1",
				Relation: "viewer",
				User:     "user:*",
				Condition: &openfgav1.RelationshipCondition{
					Name: "non_expired",
					Context: testutils.MustNewStruct(t, map[string]interface{}{
						"expiration": futureTime.Format(time.RFC3339),
					}),
				},
			},
		}

		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			storage.ReadUsersetTuplesFilter{
				Object:                      "document:1",
				Relation:                    "viewer",
				AllowedUserTypeRestrictions: []*openfgav1.RelationReference{modelgraph.WildcardRelationReference("user")},
				Conditions:                  []string{"non_expired"},
			},
			gomock.Any(),
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{expectedTuple}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
			Context: testutils.MustNewStruct(t, map[string]interface{}{
				"current_time": time.Now().Format(time.RFC3339),
			}),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeWildcard(context.Background(), req, edges[0])
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_error_when_iterator_fails", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define viewer: [user:*]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedErr := errors.New("iterator error")
		mockIter := mocks.NewMockIterator[*openfgav1.Tuple](ctrl)
		mockIter.EXPECT().Next(gomock.Any()).Return(nil, expectedErr).Times(1)
		mockIter.EXPECT().Stop().Times(1)

		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(mockIter, nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeWildcard(context.Background(), req, edges[0])
		require.Error(t, err)
		require.ErrorIs(t, err, expectedErr)
		require.Nil(t, res)
	})

	t.Run("returns_true_when_wildcard_contextual_tuple_exists", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()

		model := testutils.MustTransformDSLToProtoWithID(`
 model
  schema 1.1
 type user
 type document
  relations
   define viewer: [user:*]
`)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		resolver := New(Config{
			Model:     mg,
			Datastore: mockDatastore,
			Cache:     storage.NewNoopCache(),
		})

		contextualTuples := []*openfgav1.TupleKey{
			tuple.NewTupleKey("document:1", "viewer", "user:*"),
		}

		req, err := NewRequest(RequestParams{
			StoreID:          storeID,
			Model:            mg,
			TupleKey:         tuple.NewTupleKey("document:1", "viewer", "user:anne"),
			ContextualTuples: contextualTuples,
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeWildcard(context.Background(), req, edges[0])
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
}

func TestSpecificTypeAndRelation(t *testing.T) {
	t.Run("returns_true_when_related_object_has_permission", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define viewer: [document#owner]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			storage.ReadUsersetTuplesFilter{
				Object:   "document:1",
				Relation: "viewer",
				AllowedUserTypeRestrictions: []*openfgav1.RelationReference{{
					Type:               "document",
					RelationOrWildcard: &openfgav1.RelationReference_Relation{Relation: "owner"},
				}},
				Conditions: []string{authzGraph.NoCond},
			},
			gomock.Any(),
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "viewer", "document:2#owner")}}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)

		mockResolver.EXPECT().ResolveUnion(gomock.Any(), gomock.Cond(func(req *Request) bool {
			tk := req.GetTupleKey()
			return tk.GetObject() == "document:2" && tk.GetRelation() == "owner" && tk.GetUser() == "user:maria"
		}), gomock.Any(), nil).Return(&Response{Allowed: true}, nil).Times(1)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeAndRelation(context.Background(), req, edges[0], nil)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_false_when_related_object_has_no_permission", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define viewer: [document#owner]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "viewer", "document:2#owner")}}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)

		mockResolver.EXPECT().ResolveUnion(gomock.Any(), gomock.Any(), gomock.Any(), nil).Return(&Response{Allowed: false}, nil).Times(1)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeAndRelation(context.Background(), req, edges[0], nil)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("returns_false_when_no_related_tuples_found", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define viewer: [document#owner]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeAndRelation(context.Background(), req, edges[0], nil)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("returns_error_when_datastore_fails", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define viewer: [document#owner]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()

		expectedErr := errors.New("database error")
		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(nil, expectedErr).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeAndRelation(context.Background(), req, edges[0], nil)
		require.Error(t, err)
		require.ErrorIs(t, err, expectedErr)
		require.Nil(t, res)
	})

	t.Run("handles_context_cancellation", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define viewer: [document#owner]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()

		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(nil, context.Canceled).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeAndRelation(ctx, req, edges[0], nil)
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, res)
	})

	t.Run("respects_consistency_preference", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define viewer: [document#owner]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			gomock.Any(),
			storage.ReadUsersetTuplesOptions{
				Consistency: storage.ConsistencyOptions{Preference: openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY},
			},
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "viewer", "document:2#owner")}}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:     storeID,
			Model:       mg,
			TupleKey:    tuple.NewTupleKey("document:1", "viewer", "user:maria"),
			Consistency: openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY,
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)

		mockResolver.EXPECT().ResolveUnion(gomock.Any(), gomock.Any(), gomock.Any(), nil).Return(&Response{Allowed: true}, nil).Times(1)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeAndRelation(context.Background(), req, edges[0], nil)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
	t.Run("returns_false_when_condition_not_met", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
 model
  schema 1.1
 type user
 type document
  relations
   define owner: [user]
   define viewer: [document#owner with validTime]
 condition validTime(current_time: timestamp, expiration: timestamp) {
  current_time < expiration
 }
`)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		expiredTime := time.Now().Add(-24 * time.Hour)
		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			storage.ReadUsersetTuplesFilter{
				Object:   "document:1",
				Relation: "viewer",
				AllowedUserTypeRestrictions: []*openfgav1.RelationReference{{
					Type:               "document",
					RelationOrWildcard: &openfgav1.RelationReference_Relation{Relation: "owner"},
				}},
				Conditions: []string{"validTime"},
			},
			gomock.Any(),
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{{
			Key: tuple.NewTupleKeyWithCondition(
				"document:1",
				"viewer",
				"document:2#owner",
				"validTime",
				testutils.MustNewStruct(t, map[string]interface{}{"expiration": expiredTime.Format(time.RFC3339)})),
		}}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
			Context: testutils.MustNewStruct(t, map[string]interface{}{
				"current_time": time.Now().Format(time.RFC3339),
			}),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeAndRelation(context.Background(), req, edges[0], nil)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("returns_true_when_condition_met", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
 model
  schema 1.1
 type user
 type document
  relations
   define owner: [user]
   define viewer: [document#owner with validTime]
 condition validTime(current_time: timestamp, expiration: timestamp) {
  current_time < expiration
 }
`)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		futureTime := time.Now().Add(24 * time.Hour)
		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			storage.ReadUsersetTuplesFilter{
				Object:   "document:1",
				Relation: "viewer",
				AllowedUserTypeRestrictions: []*openfgav1.RelationReference{{
					Type:               "document",
					RelationOrWildcard: &openfgav1.RelationReference_Relation{Relation: "owner"},
				}},
				Conditions: []string{"validTime"},
			},
			gomock.Any(),
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{{
			Key: tuple.NewTupleKeyWithCondition(
				"document:1",
				"viewer",
				"document:2#owner",
				"validTime",
				testutils.MustNewStruct(t, map[string]interface{}{"expiration": futureTime.Format(time.RFC3339)})),
		}}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
			Context: testutils.MustNewStruct(t, map[string]interface{}{
				"current_time": time.Now().Format(time.RFC3339),
			}),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)

		mockResolver.EXPECT().ResolveUnion(gomock.Any(), gomock.Any(), gomock.Any(), nil).Return(&Response{Allowed: true}, nil).Times(1)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.specificTypeAndRelation(context.Background(), req, edges[0], nil)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_true_when_contextual_tuple_provides_related_object", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define viewer: [document#owner]
`)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().ReadUsersetTuples(
			gomock.Any(),
			storeID,
			storage.ReadUsersetTuplesFilter{
				Object:   "document:1",
				Relation: "viewer",
				AllowedUserTypeRestrictions: []*openfgav1.RelationReference{{
					Type:               "document",
					RelationOrWildcard: &openfgav1.RelationReference_Relation{Relation: "owner"},
				}},
				Conditions: []string{authzGraph.NoCond},
			},
			gomock.Any(),
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil).MaxTimes(1)

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, tk *openfgav1.TupleKey, opts storage.ReadUserTupleOptions) (*openfgav1.TupleKey, error) {
				return nil, storage.ErrNotFound
			})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		contextualTuples := []*openfgav1.TupleKey{
			tuple.NewTupleKey("document:1", "viewer", "document:2#owner"),
			tuple.NewTupleKey("document:2", "owner", "user:anne"),
		}

		req, err := NewRequest(RequestParams{
			StoreID:          storeID,
			Model:            mg,
			TupleKey:         tuple.NewTupleKey("document:1", "viewer", "user:anne"),
			ContextualTuples: contextualTuples,
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)

		res, err := resolver.specificTypeAndRelation(context.Background(), req, edges[0], nil)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
}

func TestTTU(t *testing.T) {
	t.Run("returns_true_when_user_has_computed_relation_on_related_object", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define parent: [document]
    define viewer: owner from parent
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().Read(
			gomock.Any(),
			storeID,
			storage.ReadFilter{
				Object:     "document:1",
				Relation:   "parent",
				User:       "document:",
				Conditions: []string{authzGraph.NoCond},
			},
			storage.ReadOptions{Consistency: storage.ConsistencyOptions{Preference: openfgav1.ConsistencyPreference_UNSPECIFIED}},
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{{
			Key: tuple.NewTupleKey("document:1", "parent", "document:2"),
		}}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)
		mockResolver.EXPECT().ResolveUnion(gomock.Any(), gomock.Cond(func(req *Request) bool {
			return req.GetTupleKey().GetObject() == "document:2" &&
				req.GetTupleKey().GetRelation() == "owner" &&
				req.GetTupleKey().GetUser() == "user:maria"
		}), gomock.Any(), nil).Return(&Response{Allowed: true}, nil).Times(1)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ttu(context.Background(), req, edges[0], nil)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_false_when_user_has_no_computed_relation_on_related_object", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define parent: [document]
    define viewer: owner from parent
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().Read(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{{
			Key: tuple.NewTupleKey("document:1", "parent", "document:2"),
		}}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)
		mockResolver.EXPECT().ResolveUnion(gomock.Any(), gomock.Any(), gomock.Any(), nil).Return(&Response{Allowed: false}, nil).Times(1)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ttu(context.Background(), req, edges[0], nil)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("returns_false_when_no_tupleset_tuples_found", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define parent: [document]
    define viewer: owner from parent
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().Read(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ttu(context.Background(), req, edges[0], nil)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("returns_error_when_datastore_fails", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define parent: [document]
    define viewer: owner from parent
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		expectedErr := errors.New("database error")
		mockDatastore.EXPECT().Read(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(nil, expectedErr).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ttu(context.Background(), req, edges[0], nil)
		require.Error(t, err)
		require.ErrorIs(t, err, expectedErr)
		require.Nil(t, res)
	})

	t.Run("handles_context_cancellation", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define parent: [document]
    define viewer: owner from parent
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		mockDatastore.EXPECT().Read(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(nil, context.Canceled).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ttu(ctx, req, edges[0], nil)
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, res)
	})

	t.Run("respects_consistency_preference", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define parent: [document]
    define viewer: owner from parent
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().Read(
			gomock.Any(),
			storeID,
			gomock.Any(),
			storage.ReadOptions{Consistency: storage.ConsistencyOptions{Preference: openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY}},
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{{
			Key: tuple.NewTupleKey("document:1", "parent", "document:2"),
		}}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:     storeID,
			Model:       mg,
			TupleKey:    tuple.NewTupleKey("document:1", "viewer", "user:maria"),
			Consistency: openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY,
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)
		mockResolver.EXPECT().ResolveUnion(gomock.Any(), gomock.Any(), gomock.Any(), nil).Return(&Response{Allowed: true}, nil).Times(1)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ttu(context.Background(), req, edges[0], nil)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("returns_false_when_condition_not_met_on_tupleset", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define parent: [document with non_expired]
    define viewer: owner from parent
  condition non_expired(current_time: timestamp, expiration: timestamp) {
   current_time < expiration
  }
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		expiredTime := time.Now().Add(-24 * time.Hour)
		mockDatastore.EXPECT().Read(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{{
			Key: &openfgav1.TupleKey{
				Object:   "document:1",
				Relation: "parent",
				User:     "document:2",
				Condition: &openfgav1.RelationshipCondition{
					Name: "non_expired",
					Context: testutils.MustNewStruct(t, map[string]interface{}{
						"expiration": expiredTime.Format(time.RFC3339),
					}),
				},
			},
		}}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
			Context: testutils.MustNewStruct(t, map[string]interface{}{
				"current_time": time.Now().Format(time.RFC3339),
			}),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)
		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ttu(context.Background(), req, edges[0], nil)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("returns_true_when_condition_met_on_tupleset", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
    define owner: [user]
    define parent: [document with non_expired]
    define viewer: owner from parent
  condition non_expired(current_time: timestamp, expiration: timestamp) {
   current_time < expiration
  }
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		futureTime := time.Now().Add(24 * time.Hour)
		mockDatastore.EXPECT().Read(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{{
			Key: &openfgav1.TupleKey{
				Object:   "document:1",
				Relation: "parent",
				User:     "document:2",
				Condition: &openfgav1.RelationshipCondition{
					Name: "non_expired",
					Context: testutils.MustNewStruct(t, map[string]interface{}{
						"expiration": futureTime.Format(time.RFC3339),
					}),
				},
			},
		}}), nil).Times(1)

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
			Context: testutils.MustNewStruct(t, map[string]interface{}{
				"current_time": time.Now().Format(time.RFC3339),
			}),
		})
		require.NoError(t, err)

		mockResolver := NewMockCheckResolver(ctrl)
		mockResolver.EXPECT().ResolveUnion(gomock.Any(), gomock.Any(), gomock.Any(), nil).Return(&Response{Allowed: true}, nil).Times(1)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, mockResolver, 10)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ttu(context.Background(), req, edges[0], nil)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
	t.Run("returns_true_when_contextual_tupleset_provides_relationship", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
 model
  schema 1.1
 type user
 type folder
  relations
   define viewer: [user]
 type document
  relations
   define parent: [folder]
   define viewer: viewer from parent
`)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().Read(
			gomock.Any(),
			storeID,
			gomock.Any(),
			gomock.Any(),
		).Return(storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil).AnyTimes()

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, tk *openfgav1.TupleKey, opts storage.ReadUserTupleOptions) (*openfgav1.TupleKey, error) {
				return nil, storage.ErrNotFound
			})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		contextualTuples := []*openfgav1.TupleKey{
			tuple.NewTupleKey("document:1", "parent", "folder:shared"),
			tuple.NewTupleKey("folder:shared", "viewer", "user:anne"),
		}

		req, err := NewRequest(RequestParams{
			StoreID:          storeID,
			Model:            mg,
			TupleKey:         tuple.NewTupleKey("document:1", "viewer", "user:anne"),
			ContextualTuples: contextualTuples,
		})
		require.NoError(t, err)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)

		edges, ok := mg.GetEdgesFromNodeID("document#viewer")
		require.True(t, ok)

		res, err := resolver.ttu(context.Background(), req, edges[0], nil)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
}

//nolint:gocyclo
func TestResolveRecursiveCheck(t *testing.T) {
	t.Run("returns_false_ttu_no_assignation", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
      define viewer: [user] or viewer from parent
	   define parent: [document]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions) (*openfgav1.TupleKey, error) {
				return nil, storage.ErrNotFound
			})

		mockDatastore.EXPECT().Read(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes().
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadFilter, opts storage.ReadOptions) (storage.TupleIterator, error) {
				// Manually check the relation and return the right data
				switch filter.Object {
				case "document:1":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "parent", "document:x")}}), nil
				case "document:2":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:2", "parent", "document:1")}}), nil
				case "document:3":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:3", "parent", "document:2")}}), nil
				case "document:4":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:4", "parent", "document:3")}}), nil
				default:
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
				}
			})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:4", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})
	t.Run("returns_true_ttu_mixed_assignation", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
      define viewer: [group] or viewer from parent
	   define parent: [document, group]
  type group
   relations
	   define viewer: member
	   define member: reader or public
	   define public: [user:*]
	   define reader: [user]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(weight2Plan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions) (*openfgav1.TupleKey, error) {
				if filter.Object == "group:g1" && filter.Relation == "reader" && filter.User == "user:u1" {
					return tuple.NewTupleKey("group:g1", "reader", "user:u1"), nil
				}

				return nil, storage.ErrNotFound
			})

		readStartingWithUserReader := []*openfgav1.Tuple{
			{
				Key: tuple.NewTupleKey("group:g1", "reader", "user:1"),
			},
		}
		mockDatastore.EXPECT().ReadStartingWithUser(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadStartingWithUserFilter, opts storage.ReadStartingWithUserOptions) (storage.TupleIterator, error) {
				// Manually check the relation and return the right data
				switch filter.Relation {
				case "reader":
					return storage.NewStaticTupleIterator(readStartingWithUserReader), nil
				default:
					return nil, storage.ErrNotFound
				}
			})

		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUsersetTuplesFilter, opts storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
			})

		mockDatastore.EXPECT().Read(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes().
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadFilter, opts storage.ReadOptions) (storage.TupleIterator, error) {
				// Manually check the relation and return the right data
				switch filter.Object {
				case "document:1":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "parent", "group:g1")}}), nil
				case "document:2":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:2", "parent", "document:1")}}), nil
				case "document:3":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:3", "parent", "document:2")}}), nil
				case "document:4":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:4", "parent", "document:3")}}), nil
				default:
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
				}
			})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:4", "viewer", "user:u1"),
		})
		require.NoError(t, err)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)
		resolver.edgeStrategies[WeightTwoStrategyName] = NewWeight2(mg, mockDatastore)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
	t.Run("returns_true_ttu_contextual_mixed_assignation", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
      define viewer: [group] or viewer from parent
	   define parent: [document, group]
  type group
   relations
	   define viewer: member
	   define member: reader or public
	   define public: [user:*]
	   define reader: [user]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(weight2Plan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions) (*openfgav1.TupleKey, error) {
				if filter.Object == "group:g1" && filter.Relation == "reader" && filter.User == "user:u1" {
					return tuple.NewTupleKey("group:g1", "reader", "user:u1"), nil
				}

				return nil, storage.ErrNotFound
			})
		contextualTuples := []*openfgav1.TupleKey{
			tuple.NewTupleKey("group:g1", "reader", "user:1"),
		}

		mockDatastore.EXPECT().ReadStartingWithUser(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadStartingWithUserFilter, opts storage.ReadStartingWithUserOptions) (storage.TupleIterator, error) {
				// Manually check the relation and return the right data
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
			})

		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUsersetTuplesFilter, opts storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
			})

		mockDatastore.EXPECT().Read(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes().
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadFilter, opts storage.ReadOptions) (storage.TupleIterator, error) {
				// Manually check the relation and return the right data
				switch filter.Object {
				case "document:1":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "parent", "group:g1")}}), nil
				case "document:2":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:2", "parent", "document:1")}}), nil
				case "document:3":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:3", "parent", "document:2")}}), nil
				case "document:4":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:4", "parent", "document:3")}}), nil
				default:
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
				}
			})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:          storeID,
			Model:            mg,
			TupleKey:         tuple.NewTupleKey("document:4", "viewer", "user:u1"),
			ContextualTuples: contextualTuples,
		})
		require.NoError(t, err)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)
		resolver.edgeStrategies[WeightTwoStrategyName] = NewWeight2(mg, mockDatastore)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
	t.Run("returns_false_userset_no_assignation", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
      define viewer: [user, document#viewer]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions) (*openfgav1.TupleKey, error) {
				return nil, storage.ErrNotFound
			})

		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes().DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUsersetTuplesFilter, opts storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
			switch filter.Object {
			case "document:1":
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "viewer", "document:x#viewer")}}), nil
			case "document:2":
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:2", "viewer", "document:1#viewer")}}), nil
			case "document:3":
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:3", "viewer", "document:2#viewer")}}), nil
			case "document:4":
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:4", "viewer", "document:3#viewer")}}), nil
			default:
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
			}
		})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:4", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})
	t.Run("returns_true_userset_mixed_assignation", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
      define viewer: [group, document#viewer, group#viewer]
  type group
   relations
	   define viewer: member
	   define member: reader or public
	   define public: [user:*]
	   define reader: [user]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(weight2Plan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions) (*openfgav1.TupleKey, error) {
				if filter.Object == "group:g1" && filter.Relation == "reader" && filter.User == "user:u1" {
					return tuple.NewTupleKey("group:g1", "reader", "user:u1"), nil
				}

				return nil, storage.ErrNotFound
			})

		readStartingWithUserReader := []*openfgav1.Tuple{
			{
				Key: tuple.NewTupleKey("group:g1", "reader", "user:1"),
			},
		}
		mockDatastore.EXPECT().ReadStartingWithUser(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadStartingWithUserFilter, opts storage.ReadStartingWithUserOptions) (storage.TupleIterator, error) {
				// Manually check the relation and return the right data
				switch filter.Relation {
				case "reader":
					return storage.NewStaticTupleIterator(readStartingWithUserReader), nil
				default:
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
				}
			})

		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes().DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUsersetTuplesFilter, opts storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
			switch filter.Object {
			case "document:1":
				if filter.AllowedUserTypeRestrictions[0].GetType() == "group" {
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "viewer", "group:g1#viewer")}}), nil
				}
			case "document:2":
				if filter.AllowedUserTypeRestrictions[0].GetType() == "document" {
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:2", "viewer", "document:1#viewer")}}), nil
				}
			case "document:3":
				if filter.AllowedUserTypeRestrictions[0].GetType() == "document" {
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:3", "viewer", "document:2#viewer")}}), nil
				}
			case "document:4":
				if filter.AllowedUserTypeRestrictions[0].GetType() == "document" {
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:4", "viewer", "document:3#viewer")}}), nil
				}
			}
			return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
		})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:4", "viewer", "user:u1"),
		})
		require.NoError(t, err)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)
		resolver.edgeStrategies[WeightTwoStrategyName] = NewWeight2(mg, mockDatastore)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
	t.Run("returns_true_userset_contextual_mixed_assignation", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
      define viewer: [group, document#viewer, group#viewer]
  type group
   relations
	   define viewer: member
	   define member: reader or public
	   define public: [user:*]
	   define reader: [user]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(weight2Plan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions) (*openfgav1.TupleKey, error) {
				if filter.Object == "group:g1" && filter.Relation == "reader" && filter.User == "user:u1" {
					return tuple.NewTupleKey("group:g1", "reader", "user:u1"), nil
				}

				return nil, storage.ErrNotFound
			})

		contextualTuples := []*openfgav1.TupleKey{
			tuple.NewTupleKey("group:g1", "reader", "user:u1"),
		}

		mockDatastore.EXPECT().ReadStartingWithUser(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadStartingWithUserFilter, opts storage.ReadStartingWithUserOptions) (storage.TupleIterator, error) {
				// Manually check the relation and return the right data
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
			})

		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes().DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUsersetTuplesFilter, opts storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
			switch filter.Object {
			case "document:1":
				if filter.AllowedUserTypeRestrictions[0].GetType() == "group" {
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "viewer", "group:g1#viewer")}}), nil
				}
			case "document:2":
				if filter.AllowedUserTypeRestrictions[0].GetType() == "document" {
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:2", "viewer", "document:1#viewer")}}), nil
				}
			case "document:3":
				if filter.AllowedUserTypeRestrictions[0].GetType() == "document" {
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:3", "viewer", "document:2#viewer")}}), nil
				}
			case "document:4":
				if filter.AllowedUserTypeRestrictions[0].GetType() == "document" {
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:4", "viewer", "document:3#viewer")}}), nil
				}
			}
			return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
		})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:          storeID,
			Model:            mg,
			TupleKey:         tuple.NewTupleKey("document:4", "viewer", "user:u1"),
			ContextualTuples: contextualTuples,
		})
		require.NoError(t, err)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)
		resolver.edgeStrategies[WeightTwoStrategyName] = NewWeight2(mg, mockDatastore)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
	t.Run("returns_true_ttu_with_wildcard", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type group
   relations
	   define viewer: [user:*] or viewer from parent
	   define parent: [group]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		readStartingWithUserReader := []*openfgav1.Tuple{
			{
				Key: tuple.NewTupleKey("group:g1", "viewer", "user:*"),
			},
		}
		mockDatastore.EXPECT().ReadStartingWithUser(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadStartingWithUserFilter, opts storage.ReadStartingWithUserOptions) (storage.TupleIterator, error) {
				// Manually check the relation and return the right data
				switch filter.Relation {
				case "viewer":
					return storage.NewStaticTupleIterator(readStartingWithUserReader), nil
				default:
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
				}
			})

		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUsersetTuplesFilter, opts storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
				if filter.Object == "group:g1" && filter.Relation == "viewer" {
					return storage.NewStaticTupleIterator(readStartingWithUserReader), nil
				}
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
			})

		mockDatastore.EXPECT().Read(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes().
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadFilter, opts storage.ReadOptions) (storage.TupleIterator, error) {
				// Manually check the relation and return the right data
				switch filter.Object {
				case "group:g2":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("group:g2", "parent", "group:g1")}}), nil
				default:
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
				}
			})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:g2", "viewer", "user:*"),
		})
		require.NoError(t, err)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
	t.Run("returns_true_userset_with_wildcard", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
      define viewer: [user:*, document#viewer]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions) (*openfgav1.TupleKey, error) {
				return nil, storage.ErrNotFound
			})

		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes().DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUsersetTuplesFilter, opts storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
			switch filter.Object {
			case "document:1":
				if len(filter.AllowedUserTypeRestrictions) > 0 {
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "viewer", "user:*")}}), nil
				}
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
			case "document:2":
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:2", "viewer", "document:1#viewer")}}), nil
			case "document:3":
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:3", "viewer", "document:2#viewer")}}), nil
			case "document:4":
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:4", "viewer", "document:3#viewer")}}), nil
			default:
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
			}
		})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:4", "viewer", "user:*"),
		})
		require.NoError(t, err)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
	t.Run("returns_true_ttu_with_mixed_wildcard", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type group
   relations
	   define viewer: [user:*] or viewer from parent or admin
	   define parent: [group]
	   define admin: [user] or admin from parent
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		readStartingWithUserReader := []*openfgav1.Tuple{
			{
				Key: tuple.NewTupleKey("group:g1", "viewer", "user:*"),
			},
		}
		mockDatastore.EXPECT().ReadStartingWithUser(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadStartingWithUserFilter, opts storage.ReadStartingWithUserOptions) (storage.TupleIterator, error) {
				// Manually check the relation and return the right data
				switch filter.Relation {
				case "viewer":
					return storage.NewStaticTupleIterator(readStartingWithUserReader), nil
				default:
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
				}
			})

		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUsersetTuplesFilter, opts storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
				if filter.Object == "group:g1" && filter.Relation == "viewer" {
					return storage.NewStaticTupleIterator(readStartingWithUserReader), nil
				}
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
			})

		mockDatastore.EXPECT().Read(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes().
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadFilter, opts storage.ReadOptions) (storage.TupleIterator, error) {
				// Manually check the relation and return the right data
				switch filter.Object {
				case "group:g2":
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("group:g2", "parent", "group:g1")}}), nil
				default:
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
				}
			})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:g2", "viewer", "user:*"),
		})
		require.NoError(t, err)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
	t.Run("returns_true_userset_with_mixed_wildcard", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type document
   relations
      define viewer: [user:*, document#viewer] or admin
	   define admin: [user, document#admin]
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions) (*openfgav1.TupleKey, error) {
				return nil, storage.ErrNotFound
			})

		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes().DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUsersetTuplesFilter, opts storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
			switch filter.Object {
			case "document:1":
				if len(filter.AllowedUserTypeRestrictions) > 0 {
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "viewer", "user:*")}}), nil
				}
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
			case "document:2":
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:2", "viewer", "document:1#viewer")}}), nil
			case "document:3":
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:3", "viewer", "document:2#viewer")}}), nil
			case "document:4":
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:4", "viewer", "document:3#viewer")}}), nil
			default:
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
			}
		})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:4", "viewer", "user:*"),
		})
		require.NoError(t, err)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("caches_recursive_edge_on_miss", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockCache := mocks.NewMockInMemoryCache[any](ctrl)
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
		   model
			schema 1.1
		   type user
		   type document
			relations
			   define viewer: [user] or viewer from parent
			   define parent: [document]
	  	`)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			Return(nil, storage.ErrNotFound).AnyTimes()

		mockDatastore.EXPECT().Read(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes().
			DoAndReturn(func(_ context.Context, _ string, filter storage.ReadFilter, _ storage.ReadOptions) (storage.TupleIterator, error) {
				if filter.Object == "document:1" {
					return storage.NewStaticTupleIterator([]*openfgav1.Tuple{{Key: tuple.NewTupleKey("document:1", "parent", "document:2")}}), nil
				}
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{}), nil
			})

		mockCache.EXPECT().Get(gomock.Any()).Return(nil).AnyTimes()
		// ResolveRecursive must write its result to the cache after resolution.
		mockCache.EXPECT().Set(gomock.Any(), gomock.Any(), gomock.Any()).MinTimes(1)

		resolver := New(Config{
			Model:                     mg,
			Datastore:                 mockDatastore,
			Cache:                     mockCache,
			Planner:                   mockPlanner,
			ConcurrencyLimit:          10,
			LastCacheInvalidationTime: time.Now().Add(-time.Hour),
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.False(t, res.GetAllowed())
	})

	t.Run("cache_hit_on_recursive_edge", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockCache := mocks.NewMockInMemoryCache[any](ctrl)
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
		   model
			schema 1.1
		   type user
		   type document
			relations
			   define viewer: [user] or viewer from parent
			   define parent: [document]
	  	`)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		// Only the non-recursive direct [user] edge calls the datastore.
		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			Return(nil, storage.ErrNotFound).AnyTimes()

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
		})
		require.NoError(t, err)

		// Pre-populate the cache for the recursive edge.
		node, ok := mg.GetNodeByID("document#viewer")
		require.True(t, ok)
		recursiveEdge, ok := mg.CanApplyRecursion(node, "", true)
		require.True(t, ok)

		recursiveKey := EdgeCacheKey(req, recursiveEdge)

		cachedTrue := &ResponseCacheEntry{
			Res:          &Response{Allowed: true},
			LastModified: time.Now(),
		}
		mockCache.EXPECT().Get(recursiveKey).Return(cachedTrue).Times(1)
		mockCache.EXPECT().Get(gomock.Any()).Return(nil).AnyTimes()
		// Non-recursive edges may still write to the cache.
		mockCache.EXPECT().Set(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes()

		resolver := New(Config{
			Model:                     mg,
			Datastore:                 mockDatastore,
			Cache:                     mockCache,
			Planner:                   mockPlanner,
			ConcurrencyLimit:          10,
			LastCacheInvalidationTime: time.Now().Add(-time.Hour),
		})

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
}

func TestResolveCheck(t *testing.T) {
	t.Run("returns_true_for_mixed_assignation", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		storeID := ulid.Make().String()
		mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
		mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
		mockPlanner := mocks.NewMockManager(ctrl)
		mockSelector := mocks.NewMockSelector(ctrl)

		model := testutils.MustTransformDSLToProtoWithID(`
  model
   schema 1.1
  type user
  type group
	relations
		define viewer: [user with xcond]
  type document
   relations
      define viewer: [group#viewer with ycond]
   condition xcond(x: string) {
 	x == '1'
	}
	 condition ycond(y: string) {
 	y == '1'
	}
 `)

		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
		mockSelector.EXPECT().Select(gomock.Any()).Return(weight2Plan).AnyTimes()
		mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

		mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions) (*openfgav1.TupleKey, error) {
				if filter.Object == "group:g1" && filter.Relation == "reader" && filter.User == "user:u1" {
					return tuple.NewTupleKey("group:g1", "reader", "user:u1"), nil
				}

				return nil, storage.ErrNotFound
			})

		readStartingWithUserReader := []*openfgav1.Tuple{
			{
				Key: &openfgav1.TupleKey{
					Object:   "group:g1",
					Relation: "viewer",
					User:     "user:u1",
					Condition: &openfgav1.RelationshipCondition{
						Name: "xcond",
						Context: testutils.MustNewStruct(t, map[string]interface{}{
							"x": "1",
						}),
					},
				},
			},
		}

		readTuples := []*openfgav1.Tuple{
			{
				Key: tuple.NewTupleKeyWithCondition(
					"document:d1",
					"viewer",
					"group:g1#viewer",
					"ycond",
					&structpb.Struct{}),
			},
		}
		mockDatastore.EXPECT().ReadStartingWithUser(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadStartingWithUserFilter, opts storage.ReadStartingWithUserOptions) (storage.TupleIterator, error) {
				// Manually check the relation and return the right data
				switch filter.ObjectType {
				case "group":
					return storage.NewStaticTupleIterator(readStartingWithUserReader), nil
				default:
					return nil, storage.ErrNotFound
				}
			})

		mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
			AnyTimes(). // Allow any number of calls
			DoAndReturn(func(ctx context.Context, sID string, filter storage.ReadUsersetTuplesFilter, opts storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
				return storage.NewStaticTupleIterator(readTuples), nil
			})

		resolver := New(Config{
			Model:            mg,
			Datastore:        mockDatastore,
			Cache:            storage.NewNoopCache(),
			Planner:          mockPlanner,
			ConcurrencyLimit: 10,
		})

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("document:d1", "viewer", "user:u1"),
		})
		require.NoError(t, err)

		resolver.edgeStrategies[DefaultStrategyName] = NewDefault(mg, resolver, 10)
		resolver.edgeStrategies[WeightTwoStrategyName] = NewWeight2(mg, mockDatastore)

		_, err = resolver.ResolveCheck(context.Background(), req)
		require.Error(t, err)
	})
}

func TestEdgeCacheKey_CollisionFreedom(t *testing.T) {
	// EdgeCacheKey uses: storeID, modelID, object, user, relationDefinition, edgeType, to.UniqueLabel, tuplesetRelation, invariantCacheKey.
	// All collision scenarios share the same relationDefinition across sibling edges (it's always set to the
	// parent relation that generated the edge). The remaining fields must uniquely identify each edge.

	storeID := ulid.Make().String()

	buildKeys := func(t *testing.T, modelDSL, nodeID, userType, object, relation, user string) []keys.Key {
		t.Helper()
		model := testutils.MustTransformDSLToProtoWithID(modelDSL)
		mg, err := modelgraph.New(model)
		require.NoError(t, err)

		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey(object, relation, user),
		})
		require.NoError(t, err)

		node, ok := mg.GetNodeByID(nodeID)
		require.True(t, ok, "node %q not found", nodeID)

		edges, err := mg.FlattenNode(node, userType, false, "")
		require.NoError(t, err)

		cacheKeys := make([]keys.Key, len(edges))
		for i, edge := range edges {
			cacheKeys[i] = EdgeCacheKey(req, edge)
		}
		return cacheKeys
	}

	assertAllDistinct := func(t *testing.T, cacheKeys []keys.Key) {
		t.Helper()
		seen := make(map[keys.Key]struct{}, len(cacheKeys))
		for _, k := range cacheKeys {
			_, exists := seen[k]
			require.False(t, exists, "duplicate cache key %q", k.String())
			seen[k] = struct{}{}
		}
	}

	t.Run("direct_type_and_wildcard_via_computed_relation", func(t *testing.T) {
		// define viewer: [user, user:*]  +  define can_access: viewer
		// FlattenNode(can_access) yields two DirectEdges sharing relDef="document#viewer"
		// but targeting different nodes ("user" vs "user:*").
		keys := buildKeys(t, `
			model
			  schema 1.1
			type user
			type document
			  relations
			    define viewer: [user, user:*]
			    define can_access: viewer
		`, "document#can_access", "user", "document:1", "can_access", "user:alice")
		require.Len(t, keys, 2)
		assertAllDistinct(t, keys)
	})

	t.Run("intersection_branches_in_union_via_computed_relation", func(t *testing.T) {
		// define viewer: (writer and admin) or (editor and contributor)  +  define can_access: viewer
		// FlattenNode(can_access) yields two RewriteEdges sharing relDef="document#viewer"
		// but targeting different intersection operator nodes (distinct ULIDs).
		keys := buildKeys(t, `
			model
			  schema 1.1
			type user
			type document
			  relations
			    define writer: [user]
			    define admin: [user]
			    define editor: [user]
			    define contributor: [user]
			    define viewer: (writer and admin) or (editor and contributor)
			    define can_access: viewer
		`, "document#can_access", "user", "document:1", "can_access", "user:alice")
		require.Len(t, keys, 2)
		assertAllDistinct(t, keys)
	})

	t.Run("multiple_ttu_paths_to_different_targets", func(t *testing.T) {
		// define viewer: viewer from org_parent or viewer from team_parent  +  define can_access: viewer
		// FlattenNode(can_access) yields two TTUEdges sharing relDef="document#viewer"
		// but targeting different nodes ("org#viewer" vs "team#viewer").
		keys := buildKeys(t, `
			model
			  schema 1.1
			type user
			type org
			  relations
			    define viewer: [user]
			type team
			  relations
			    define viewer: [user]
			type document
			  relations
			    define org_parent: [org]
			    define team_parent: [team]
			    define viewer: viewer from org_parent or viewer from team_parent
			    define can_access: viewer
		`, "document#can_access", "user", "document:1", "can_access", "user:alice")
		require.Len(t, keys, 2)
		assertAllDistinct(t, keys)
	})

	t.Run("multiple_ttu_paths_to_same_target_via_different_tupleset", func(t *testing.T) {
		// define viewer: admin from parent or admin from owner  (both parent and owner: [org])
		// FlattenNode(can_access) yields two TTUEdges sharing relDef="document#viewer" AND
		// the same to.UniqueLabel="org#admin", differing only in tuplesetRelation.
		keys := buildKeys(t, `
			model
			  schema 1.1
			type user
			type org
			  relations
			    define admin: [user]
			type document
			  relations
			    define parent: [org]
			    define owner: [org]
			    define viewer: admin from parent or admin from owner
			    define can_access: viewer
		`, "document#can_access", "user", "document:1", "can_access", "user:alice")
		require.Len(t, keys, 2)
		assertAllDistinct(t, keys)
	})

	t.Run("direct_edge_and_ttu_to_same_target", func(t *testing.T) {
		// define viewer: [group#member] or member from parent  (parent: [group])
		// FlattenNode(can_access) yields a DirectEdge and a TTUEdge, both targeting
		// "group#member", sharing relDef="document#viewer" and to.UniqueLabel,
		// differing only in tuplesetRelation ("" vs "document#parent").
		keys := buildKeys(t, `
			model
			  schema 1.1
			type user
			type group
			  relations
			    define member: [user]
			type document
			  relations
			    define parent: [group]
			    define viewer: [group#member] or member from parent
			    define can_access: viewer
		`, "document#can_access", "user", "document:1", "can_access", "user:alice")
		require.Len(t, keys, 2)
		assertAllDistinct(t, keys)
	})
}

func TestNodeCacheKey_CollisionFreedom(t *testing.T) {
	// NodeCacheKey uses: storeID, modelID, object, user, node.UniqueLabel, node type, invariantCacheKey.
	// Changing any of them must produce a distinct key, and no NodeCacheKey may equal the
	// EdgeCacheKey of an edge it groups.
	modelDSL := `
		model
		  schema 1.1
		type user
		type document
		  relations
		    define a: [user]
		    define b: [user]
		    define c: [user]
		    define d: [user]
		    define viewer: [user, user:*]
		    define editor: (a and b) or (c and d)`

	mg, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(modelDSL))
	require.NoError(t, err)
	otherMg, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(modelDSL))
	require.NoError(t, err)
	require.NotEqual(t, mg.GetModelID(), otherMg.GetModelID())

	storeID := ulid.Make().String()

	newReq := func(t *testing.T, params RequestParams) *Request {
		t.Helper()
		if params.StoreID == "" {
			params.StoreID = storeID
		}
		if params.Model == nil {
			params.Model = mg
		}
		if params.TupleKey == nil {
			params.TupleKey = tuple.NewTupleKey("document:1", "viewer", "user:alice")
		}
		req, err := NewRequest(params)
		require.NoError(t, err)
		return req
	}

	viewer, ok := mg.GetNodeByID("document#viewer")
	require.True(t, ok)
	otherViewer, ok := otherMg.GetNodeByID("document#viewer")
	require.True(t, ok)

	// editor is a rewrite to a union of two sibling intersection operator nodes.
	editorEdges, ok := mg.GetEdgesFromNodeID("document#editor")
	require.True(t, ok)
	intersections, ok := mg.GetEdgesFromNode(editorEdges[0].GetTo())
	require.True(t, ok)
	require.Len(t, intersections, 2)

	base := newReq(t, RequestParams{})

	reqContext, err := structpb.NewStruct(map[string]any{"x": 1})
	require.NoError(t, err)

	cacheKeys := map[string]keys.Key{
		"base":                NodeCacheKey(base, viewer),
		"first_intersection":  NodeCacheKey(base, intersections[0].GetTo()),
		"second_intersection": NodeCacheKey(base, intersections[1].GetTo()),
		"other_store":         NodeCacheKey(newReq(t, RequestParams{StoreID: ulid.Make().String()}), viewer),
		"other_model":         NodeCacheKey(newReq(t, RequestParams{Model: otherMg}), otherViewer),
		"other_object":        NodeCacheKey(newReq(t, RequestParams{TupleKey: tuple.NewTupleKey("document:2", "viewer", "user:alice")}), viewer),
		"other_user":          NodeCacheKey(newReq(t, RequestParams{TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:bob")}), viewer),
		"wildcard_user":       NodeCacheKey(newReq(t, RequestParams{TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:*")}), viewer),
		"with_context":        NodeCacheKey(newReq(t, RequestParams{Context: reqContext}), viewer),
		"with_contextual_tuples": NodeCacheKey(newReq(t, RequestParams{
			ContextualTuples: []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "user:bob")},
		}), viewer),
	}

	viewerEdges, err := mg.FlattenNode(viewer, "user", false, "")
	require.NoError(t, err)
	for _, edge := range viewerEdges {
		cacheKeys["edge_"+edge.GetTo().GetUniqueLabel()] = EdgeCacheKey(base, edge)
	}

	seen := make(map[keys.Key]string, len(cacheKeys))
	for name, k := range cacheKeys {
		other, exists := seen[k]
		require.False(t, exists, "cache key for %q collides with %q", name, other)
		seen[k] = name
	}
}

func TestLogicalEdge_CacheKey(t *testing.T) {
	mg, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(`
		model
		  schema 1.1
		type user
		type group
		  relations
		    define member: [user] or admin
		    define admin: [user]`))
	require.NoError(t, err)

	req, err := NewRequest(RequestParams{
		StoreID:  ulid.Make().String(),
		Model:    mg,
		TupleKey: tuple.NewTupleKey("group:1", "member", "user:maria"),
	})
	require.NoError(t, err)

	node, ok := mg.GetNodeByID("group#member")
	require.True(t, ok)

	edges, err := mg.FlattenNode(node, "user", false, "")
	require.NoError(t, err)
	require.Len(t, edges, 2)

	tests := []struct {
		name        string
		edge        LogicalEdge
		expected    keys.Key
		expectedErr error
	}{
		{
			name:     "single_edge_without_node",
			edge:     LogicalEdge{Edges: edges[:1]},
			expected: EdgeCacheKey(req, edges[0]),
		},
		{
			name:     "single_edge_with_node_uses_edge_key",
			edge:     LogicalEdge{Node: node, Edges: edges[:1]},
			expected: EdgeCacheKey(req, edges[0]),
		},
		{
			name:     "group_uses_node_key",
			edge:     LogicalEdge{Node: node, Edges: edges},
			expected: NodeCacheKey(req, node),
		},
		{
			name:        "multiple_edges_without_node",
			edge:        LogicalEdge{Edges: edges},
			expectedErr: ErrInvalidLogicalEdge,
		},
		{
			name:        "no_edges_without_node",
			edge:        LogicalEdge{},
			expectedErr: ErrInvalidLogicalEdge,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key, err := tt.edge.CacheKey(req)
			if tt.expectedErr != nil {
				require.ErrorIs(t, err, tt.expectedErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.expected, key)
		})
	}
}

// TestCheck_NestedRecursiveRelations is a regression test for
// https://github.com/openfga/openfga/issues/3195.
//
// The model has two independently-recursive relations: descendant_principal
// (recursive via child_group) and admin (recursive via parent_group, nested
// inside descendant_principal's union via member). ResolveRecursive unwinds
// descendant_principal by flattening its non-recursive operands; that flatten
// must only skip edges belonging to descendant_principal itself and must keep
// the unrelated "admin from parent_group" edge, since that's the only path
// that can satisfy the check for group:g2 (which has no child_group tuples).
func TestCheck_NestedRecursiveRelations(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	storeID := ulid.Make().String()
	mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
	mockPlanner := mocks.NewMockManager(ctrl)
	mockSelector := mocks.NewMockSelector(ctrl)

	mockDatastore.EXPECT().Resolver(gomock.Any()).AnyTimes()

	model := testutils.MustTransformDSLToProtoWithID(`
		model
		  schema 1.1
		type user
		type group
		  relations
		    define admin: direct_admin or admin from parent_group
		    define child_group: [group]
		    define descendant_principal: member or descendant_principal from child_group
		    define direct_admin: [user]
		    define direct_member: [user]
		    define member: direct_member or admin
		    define parent_group: [group]
	`)

	mg, err := modelgraph.New(model)
	require.NoError(t, err)

	mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
	mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
	mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

	// Tuples:
	//   group:g1#direct_admin@user:u1
	//   group:g1#child_group@group:g2
	//   group:g2#parent_group@group:g1
	mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
		AnyTimes().
		DoAndReturn(func(_ context.Context, _ string, filter storage.ReadUserTupleFilter, _ storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
			if filter.Object == "group:g1" && filter.Relation == "direct_admin" && filter.User == "user:u1" {
				return &openfgav1.Tuple{Key: tuple.NewTupleKey("group:g1", "direct_admin", "user:u1")}, nil
			}
			return nil, storage.ErrNotFound
		})

	mockDatastore.EXPECT().Read(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
		AnyTimes().
		DoAndReturn(func(_ context.Context, _ string, filter storage.ReadFilter, _ storage.ReadOptions) (storage.TupleIterator, error) {
			if filter.Object == "group:g2" && filter.Relation == "parent_group" {
				return storage.NewStaticTupleIterator([]*openfgav1.Tuple{
					{Key: tuple.NewTupleKey("group:g2", "parent_group", "group:g1")},
				}), nil
			}
			return storage.NewStaticTupleIterator(nil), nil
		})

	mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
		AnyTimes().
		Return(storage.NewStaticTupleIterator(nil), nil)

	resolver := New(Config{
		Model:            mg,
		Datastore:        mockDatastore,
		Cache:            storage.NewNoopCache(),
		Planner:          mockPlanner,
		ConcurrencyLimit: 10,
	})

	t.Run("allowed_through_nested_recursive_relation_on_descendant", func(t *testing.T) {
		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:g2", "descendant_principal", "user:u1"),
		})
		require.NoError(t, err)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})

	t.Run("allowed_directly_on_ancestor", func(t *testing.T) {
		req, err := NewRequest(RequestParams{
			StoreID:  storeID,
			Model:    mg,
			TupleKey: tuple.NewTupleKey("group:g1", "descendant_principal", "user:u1"),
		})
		require.NoError(t, err)

		res, err := resolver.ResolveCheck(context.Background(), req)
		require.NoError(t, err)
		require.True(t, res.GetAllowed())
	})
}

// TestCheck_MultiBranchRecursionOnSameRelation ensures that two recursive edges
// on the same relation (cycle) are handled properly.
func TestCheck_MultiBranchRecursionOnSameRelation(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t)
	})

	model := testutils.MustTransformDSLToProtoWithID(`
		model
		  schema 1.1
		type user
		type group
		  relations
		    define parent: [group]
		    define child: [group]
		    define member: [user] or member from parent or member from child
	`)

	mg, err := modelgraph.New(model)
	require.NoError(t, err)

	tests := []struct {
		name string
		// readTuples is keyed by "object#relation" and serves the TTU reads.
		readTuples map[string][]*openfgav1.Tuple
		// userTuples are the direct group#member assignments.
		userTuples []*openfgav1.TupleKey
		checkTuple *openfgav1.TupleKey
		expected   *Response
	}{
		{
			name: "allowed_through_parent_branch_only",
			readTuples: map[string][]*openfgav1.Tuple{
				"group:g2#parent": {{Key: tuple.NewTupleKey("group:g2", "parent", "group:g1")}},
			},
			userTuples: []*openfgav1.TupleKey{tuple.NewTupleKey("group:g1", "member", "user:u1")},
			checkTuple: tuple.NewTupleKey("group:g2", "member", "user:u1"),
			expected:   &Response{Allowed: true},
		},
		{
			name: "allowed_through_child_branch_only",
			readTuples: map[string][]*openfgav1.Tuple{
				"group:g2#child": {{Key: tuple.NewTupleKey("group:g2", "child", "group:g1")}},
			},
			userTuples: []*openfgav1.TupleKey{tuple.NewTupleKey("group:g1", "member", "user:u1")},
			checkTuple: tuple.NewTupleKey("group:g2", "member", "user:u1"),
			expected:   &Response{Allowed: true},
		},
		{
			name: "allowed_through_alternating_parent_and_child_branches",
			readTuples: map[string][]*openfgav1.Tuple{
				"group:g3#parent": {{Key: tuple.NewTupleKey("group:g3", "parent", "group:g2")}},
				"group:g2#child":  {{Key: tuple.NewTupleKey("group:g2", "child", "group:g1")}},
			},
			userTuples: []*openfgav1.TupleKey{tuple.NewTupleKey("group:g1", "member", "user:u1")},
			checkTuple: tuple.NewTupleKey("group:g3", "member", "user:u1"),
			expected:   &Response{Allowed: true},
		},
		{
			name: "not_allowed_and_terminates_on_mutual_cycle",
			readTuples: map[string][]*openfgav1.Tuple{
				"group:g1#parent": {{Key: tuple.NewTupleKey("group:g1", "parent", "group:g2")}},
				"group:g2#parent": {{Key: tuple.NewTupleKey("group:g2", "parent", "group:g1")}},
				"group:g1#child":  {{Key: tuple.NewTupleKey("group:g1", "child", "group:g2")}},
				"group:g2#child":  {{Key: tuple.NewTupleKey("group:g2", "child", "group:g1")}},
			},
			checkTuple: tuple.NewTupleKey("group:g2", "member", "user:u1"),
			expected:   &Response{Allowed: false},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			storeID := ulid.Make().String()
			mockDatastore := mocks.NewMockRelationshipTupleReader(ctrl)
			mockPlanner := mocks.NewMockManager(ctrl)
			mockSelector := mocks.NewMockSelector(ctrl)

			mockPlanner.EXPECT().GetPlanSelector(gomock.Any()).Return(mockSelector).AnyTimes()
			mockSelector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
			mockSelector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()
			mockDatastore.EXPECT().ReadUserTuple(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
				AnyTimes().
				DoAndReturn(func(_ context.Context, _ string, filter storage.ReadUserTupleFilter, _ storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
					for _, tk := range tt.userTuples {
						if tk.GetObject() == filter.Object && tk.GetRelation() == filter.Relation && tk.GetUser() == filter.User {
							return &openfgav1.Tuple{Key: tk}, nil
						}
					}
					return nil, storage.ErrNotFound
				})
			mockDatastore.EXPECT().Read(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
				AnyTimes().
				DoAndReturn(func(_ context.Context, _ string, filter storage.ReadFilter, _ storage.ReadOptions) (storage.TupleIterator, error) {
					return storage.NewStaticTupleIterator(tt.readTuples[filter.Object+"#"+filter.Relation]), nil
				})
			mockDatastore.EXPECT().ReadUsersetTuples(gomock.Any(), storeID, gomock.Any(), gomock.Any()).
				AnyTimes().
				Return(storage.NewStaticTupleIterator(nil), nil)
			// Returning nil routes the strategy-selection gate to DefaultPlan, which this
			// recursive model exercises. Without this stub the gate's Querier call is
			// unexpected, and gomock's Goexit inside a resolver worker goroutine deadlocks
			// the whole check instead of failing.
			mockDatastore.EXPECT().Resolver(gomock.Any()).Return(nil).AnyTimes()
			// ReadStartingWithUser is deliberately not stubbed: the bottom-up recursive
			// strategy must never run for this model, so a call there fails the test.

			resolver := New(Config{
				Model:            mg,
				Datastore:        mockDatastore,
				Cache:            storage.NewNoopCache(),
				Planner:          mockPlanner,
				ConcurrencyLimit: 10,
			})

			req, err := NewRequest(RequestParams{
				StoreID:  storeID,
				Model:    mg,
				TupleKey: tt.checkTuple,
			})
			require.NoError(t, err)

			res, err := resolver.ResolveCheck(context.Background(), req)
			require.NoError(t, err)
			require.Equal(t, tt.expected.GetAllowed(), res.GetAllowed())
		})
	}
}

func TestCheck_LogicalDirectGroupingOperand(t *testing.T) {
	tests := []struct {
		name   string
		dsl    string
		tuples []*openfgav1.TupleKey
	}{
		{
			name: "exclusion_base_is_multi_type_direct_assignment",
			dsl: `
				model
				  schema 1.1
				type user
				type document
				  relations
				    define blocked: [user]
				    define viewer: [user, user:*] but not blocked`,
			tuples: []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "user:maria")},
		},
		{
			name: "intersection_operand_is_multi_type_direct_assignment",
			dsl: `
				model
				  schema 1.1
				type user
				type document
				  relations
				    define c: [user]
				    define viewer: [user, user:*] and c`,
			tuples: []*openfgav1.TupleKey{
				tuple.NewTupleKey("document:1", "viewer", "user:maria"),
				tuple.NewTupleKey("document:1", "c", "user:maria"),
			},
		},
		{
			// control: union flattens through the grouping node, so it never reaches ResolveLogicalEdge with it
			name: "control_union_with_multi_type_direct_assignment",
			dsl: `
				model
				  schema 1.1
				type user
				type document
				  relations
				    define c: [user]
				    define viewer: [user, user:*] or c`,
			tuples: []*openfgav1.TupleKey{tuple.NewTupleKey("document:1", "viewer", "user:maria")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mg, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(tt.dsl))
			require.NoError(t, err)

			ds := memory.New()
			storeID := ulid.Make().String()
			require.NoError(t, ds.Write(context.Background(), storeID, nil, tt.tuples))

			// The SQL-capable reader makes the grouping node's edges a group LogicalEdge; the
			// default planner resolves it through DefaultStrategy against ds.
			resolver := New(Config{
				Model:                   mg,
				Datastore:               sqlCapableReader{ds},
				Cache:                   storage.NewNoopCache(),
				Planner:                 newDefaultPlanner(gomock.NewController(t)),
				ConcurrencyLimit:        10,
				SQLOptimizationsEnabled: true,
			})

			req, err := NewRequest(RequestParams{
				StoreID:  storeID,
				Model:    mg,
				TupleKey: tuple.NewTupleKey("document:1", "viewer", "user:maria"),
			})
			require.NoError(t, err)

			res, err := resolver.ResolveCheck(context.Background(), req)
			require.NoError(t, err, "ResolveCheck must not fail for a valid model/tuple")
			require.True(t, res.GetAllowed())
		})
	}
}

// TestCheck_WeightOneGroupIsPlannedOnce asserts that once a weight-1 group is planned, nested
// weight-1 operators inside it (e.g. the `and` in `([user] and rel2) or rel3`) are not planned
// again, while a weight > 1 sibling (`viewer from parent`) still plans its own subproblem.
func TestCheck_WeightOneGroupIsPlannedOnce(t *testing.T) {
	tests := []struct {
		name string
		dsl  string
		// tuples grant access only through the last evaluated branch, so no branch is short-circuited.
		tuples   []*openfgav1.TupleKey
		expected bool
		// plannedNodes are the node IDs whose group must be planned exactly once; no other node is planned.
		plannedNodes []string
	}{
		{
			name: "nested_intersection_inside_weight_one_union",
			dsl: `
				model
				  schema 1.1
				type user
				type document
				  relations
				    define rel2: [user]
				    define rel3: [user]
				    define rel1: ([user] and rel2) or rel3`,
			tuples: []*openfgav1.TupleKey{
				tuple.NewTupleKey("document:1", "rel1", "user:maria"),
				tuple.NewTupleKey("document:1", "rel2", "user:maria"),
			},
			expected:     true,
			plannedNodes: []string{"document#rel1"},
		},
		{
			name: "nested_exclusion_inside_weight_one_union",
			dsl: `
				model
				  schema 1.1
				type user
				type document
				  relations
				    define rel2: [user]
				    define rel3: [user]
				    define rel1: ([user] but not rel2) or rel3`,
			tuples: []*openfgav1.TupleKey{
				tuple.NewTupleKey("document:1", "rel1", "user:maria"),
			},
			expected:     true,
			plannedNodes: []string{"document#rel1"},
		},
		{
			name: "nested_intersection_with_weight_two_sibling",
			dsl: `
				model
				  schema 1.1
				type user
				type folder
				  relations
				    define editor: [user]
				    define viewer: [user] or editor
				type document
				  relations
				    define parent: [folder]
				    define rel2: [user]
				    define rel3: [user]
				    define rel1: ([user] and rel2) or rel3 or viewer from parent`,
			tuples: []*openfgav1.TupleKey{
				// the intersection is evaluated (rel1 direct) but false (no rel2)
				tuple.NewTupleKey("document:1", "rel1", "user:maria"),
				tuple.NewTupleKey("document:1", "parent", "folder:1"),
				tuple.NewTupleKey("folder:1", "editor", "user:maria"),
			},
			expected:     true,
			plannedNodes: []string{"document#rel1", "folder#viewer"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mg, err := modelgraph.New(testutils.MustTransformDSLToProtoWithID(tt.dsl))
			require.NoError(t, err)

			ds := memory.New()
			storeID := ulid.Make().String()
			require.NoError(t, ds.Write(context.Background(), storeID, nil, tt.tuples))

			selector := mocks.NewMockSelector(ctrl)
			selector.EXPECT().Select(gomock.Any()).Return(DefaultPlan).AnyTimes()
			selector.EXPECT().UpdateStats(gomock.Any(), gomock.Any()).AnyTimes()

			var mu sync.Mutex
			nodePlanKeys := map[string]int{}
			manager := mocks.NewMockManager(ctrl)
			manager.EXPECT().GetPlanSelector(gomock.Any()).DoAndReturn(func(k keys.Key) planner.Selector {
				if strings.Contains(string(k.Bytes()), "NODE") {
					mu.Lock()
					nodePlanKeys[k.String()]++
					mu.Unlock()
				}
				return selector
			}).AnyTimes()

			resolver := New(Config{
				Model:                   mg,
				Datastore:               sqlCapableReader{ds},
				Cache:                   storage.NewNoopCache(),
				Planner:                 manager,
				ConcurrencyLimit:        10,
				SQLOptimizationsEnabled: true,
			})

			req, err := NewRequest(RequestParams{
				StoreID:  storeID,
				Model:    mg,
				TupleKey: tuple.NewTupleKey("document:1", "rel1", "user:maria"),
			})
			require.NoError(t, err)

			res, err := resolver.ResolveCheck(context.Background(), req)
			require.NoError(t, err)
			require.Equal(t, tt.expected, res.GetAllowed())

			expectedKeys := map[string]int{}
			for _, id := range tt.plannedNodes {
				node, ok := mg.GetNodeByID(id)
				require.True(t, ok, id)
				expectedKeys[createNodePlanKey(req, node).String()] = 1
			}
			require.Equal(t, expectedKeys, nodePlanKeys)
		})
	}
}
