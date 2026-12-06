package test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/internal/graph"
	"github.com/openfga/openfga/pkg/server/commands"
	"github.com/openfga/openfga/pkg/storage"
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

// listObjectsReadCounter counts the reverse and point reads used by this test model.
type listObjectsReadCounter struct {
	storage.OpenFGADatastore
	reads atomic.Uint32
}

func (d *listObjectsReadCounter) ReadStartingWithUser(
	ctx context.Context, store string, filter storage.ReadStartingWithUserFilter, opts storage.ReadStartingWithUserOptions,
) (storage.TupleIterator, error) {
	iter, err := d.OpenFGADatastore.ReadStartingWithUser(ctx, store, filter, opts)
	d.reads.Add(1)
	return iter, err
}

func (d *listObjectsReadCounter) ReadUserTuple(
	ctx context.Context, store string, filter storage.ReadUserTupleFilter, opts storage.ReadUserTupleOptions,
) (*openfgav1.Tuple, error) {
	tuple, err := d.OpenFGADatastore.ReadUserTuple(ctx, store, filter, opts)
	d.reads.Add(1)
	return tuple, err
}

func TestListObjectsWarmsCheckCacheForStreaming(t *testing.T) {
	ds := &listObjectsReadCounter{OpenFGADatastore: memory.New()}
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
	unaryReads := ds.reads.Load()

	stream := &listObjectsStreamRecorder{}
	_, err = query.ExecuteStreamed(ctx, &openfgav1.StreamedListObjectsRequest{
		StoreId:  storeID,
		Type:     "document",
		Relation: "viewer",
		User:     "user:alice",
	}, stream)
	require.NoError(t, err)
	require.Equal(t, unary.Objects, stream.objects)
	streamedReads := ds.reads.Load() - unaryReads
	require.Less(t, streamedReads, unaryReads)
}
