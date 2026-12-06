package test

import (
	"testing"

	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/internal/graph"
	"github.com/openfga/openfga/pkg/server/commands"
	"github.com/openfga/openfga/pkg/storage/memory"
	"github.com/openfga/openfga/pkg/testutils"
	"github.com/openfga/openfga/pkg/tuple"
	"github.com/openfga/openfga/pkg/typesystem"
)

type listObjectsStreamRecorder struct {
	openfgav1.OpenFGAService_StreamedListObjectsServer
	objects []string
}

func (r *listObjectsStreamRecorder) Send(resp *openfgav1.StreamedListObjectsResponse) error {
	r.objects = append(r.objects, resp.GetObject())
	return nil
}

func TestListObjectsWarmsCheckCacheForStreaming(t *testing.T) {
	ds := memory.New()
	t.Cleanup(ds.Close)

	model := testutils.MustTransformDSLToProtoWithID(`
		model
			schema 1.1
		type user
		type document
			relations
				define blocked: [user]
				define viewer: [user] but not blocked
	`)
	ts, err := typesystem.New(model)
	require.NoError(t, err)
	ctx := typesystem.ContextWithTypesystem(t.Context(), ts)
	storeID := ulid.Make().String()
	require.NoError(t, ds.Write(ctx, storeID, nil, []*openfgav1.TupleKey{
		tuple.NewTupleKey("document:1", "viewer", "user:alice"),
	}))

	resolver, closeResolver, err := graph.NewOrderedCheckResolvers(
		graph.WithCachedCheckResolverOpts(true),
	).Build()
	require.NoError(t, err)
	t.Cleanup(closeResolver)

	// The reverse-expand path runs Check on candidates from the exclusion.
	query, err := commands.NewListObjectsQuery(ds, resolver, storeID, commands.WithListObjectsPipelineEnabled(false))
	require.NoError(t, err)

	unary, err := query.Execute(ctx, &openfgav1.ListObjectsRequest{
		StoreId:  storeID,
		Type:     "document",
		Relation: "viewer",
		User:     "user:alice",
	})
	require.NoError(t, err)
	require.Equal(t, []string{"document:1"}, unary.Objects)

	stream := &listObjectsStreamRecorder{}
	streamed, err := query.ExecuteStreamed(ctx, &openfgav1.StreamedListObjectsRequest{
		StoreId:  storeID,
		Type:     "document",
		Relation: "viewer",
		User:     "user:alice",
	}, stream)
	require.NoError(t, err)
	require.Equal(t, unary.Objects, stream.objects)
	require.Less(t, streamed.DatastoreQueryCount.Load(), unary.ResolutionMetadata.DatastoreQueryCount.Load())
}
