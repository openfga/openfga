package storagewrappers

import (
	"context"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/pkg/storage"
	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/adapter/query"
)

// ContextTracerWrapper is a wrapper for a datastore that introduces a new context to the underlying datastore methods.
// Its purpose is to prevent the closure of the underlying database connection in case the original context is cancelled,
// such as when a client cancels the context. This ensures that ongoing queries are allowed to complete even if the
// original context is cancelled, helping to avoid unnecessary database connection churn.
type ContextTracerWrapper struct {
	storage.OpenFGADatastore
}

var _ storage.OpenFGADatastore = (*ContextTracerWrapper)(nil)

// NewContextWrapper creates a new instance of [ContextTracerWrapper], wrapping the specified datastore. It is crucial
// for [ContextTracerWrapper] to be the first wrapper around the datastore for traces to function correctly.
func NewContextWrapper(inner storage.OpenFGADatastore) *ContextTracerWrapper {
	return &ContextTracerWrapper{inner}
}

// queryContext generates a new context that is independent of the provided
// context timeout.
func queryContext(ctx context.Context) context.Context {
	return context.WithoutCancel(ctx)
}

// Close ensures proper cleanup and closure of resources associated with the OpenFGADatastore.
func (c *ContextTracerWrapper) Close() {
	c.OpenFGADatastore.Close()
}

// Querier see [storage.RelationshipTupleReader].Querier. Statements ignore the request's cancellation.
func (c *ContextTracerWrapper) Querier(consistency openfgav1.ConsistencyPreference) adapter.Querier {
	inner := c.OpenFGADatastore.Querier(consistency)
	if inner == nil {
		return nil
	}
	return &contextQuerier{Querier: inner}
}

type contextQuerier struct {
	adapter.Querier
}

// Execute holds the derived context's cancel until the rows are exhausted or closed.
func (q *contextQuerier) Execute(ctx context.Context, stmt *query.Statement) (adapter.Rows, error) {
	queryCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	deadline, ok := ctx.Deadline()
	if ok {
		queryCtx, cancel = context.WithDeadline(queryCtx, deadline)
	}

	rows, err := q.Querier.Execute(queryCtx, stmt)
	if err != nil {
		cancel()
		return nil, err
	}
	return &contextRows{Rows: rows, cancel: cancel}, nil
}

type contextRows struct {
	adapter.Rows
	cancel context.CancelFunc
	done   bool
	err    error
}

func (r *contextRows) Next() bool {
	ok := r.Rows.Next()
	if !ok {
		r.finish()
	}
	return ok
}

func (r *contextRows) Close() error {
	err := r.Rows.Close()
	r.finish()
	return err
}

// Err returns the error saved when the rows finished, so it can't report the cleanup cancellation.
func (r *contextRows) Err() error {
	if r.done {
		return r.err
	}
	return r.Rows.Err()
}

// finish saves the delegate's terminal error before cancelling. For SQL rows, Rows.Err can
// report the cancellation of the query context if the rows were not read to the end.
func (r *contextRows) finish() {
	if r.done {
		return
	}
	r.done = true
	r.err = r.Rows.Err()
	r.cancel()
}

// Read see [storage.RelationshipTupleReader.ReadUserTuple].
func (c *ContextTracerWrapper) Read(ctx context.Context, store string, filter storage.ReadFilter, options storage.ReadOptions) (storage.TupleIterator, error) {
	queryCtx := queryContext(ctx)

	return c.OpenFGADatastore.Read(queryCtx, store, filter, options)
}

// ReadPage see [storage.RelationshipTupleReader.ReadPage].
func (c *ContextTracerWrapper) ReadPage(ctx context.Context, store string, filter storage.ReadFilter, options storage.ReadPageOptions) ([]*openfgav1.Tuple, string, error) {
	queryCtx := queryContext(ctx)

	return c.OpenFGADatastore.ReadPage(queryCtx, store, filter, options)
}

// ReadUserTuple see [storage.RelationshipTupleReader].ReadUserTuple.
func (c *ContextTracerWrapper) ReadUserTuple(ctx context.Context, store string, filter storage.ReadUserTupleFilter, options storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
	queryCtx := queryContext(ctx)

	return c.OpenFGADatastore.ReadUserTuple(queryCtx, store, filter, options)
}

// ReadUsersetTuples see [storage.RelationshipTupleReader].ReadUsersetTuples.
func (c *ContextTracerWrapper) ReadUsersetTuples(ctx context.Context, store string, filter storage.ReadUsersetTuplesFilter, options storage.ReadUsersetTuplesOptions) (storage.TupleIterator, error) {
	queryCtx := queryContext(ctx)

	return c.OpenFGADatastore.ReadUsersetTuples(queryCtx, store, filter, options)
}

// ReadStartingWithUser see [storage.RelationshipTupleReader].ReadStartingWithUser.
func (c *ContextTracerWrapper) ReadStartingWithUser(ctx context.Context, store string, opts storage.ReadStartingWithUserFilter, options storage.ReadStartingWithUserOptions) (storage.TupleIterator, error) {
	queryCtx := queryContext(ctx)

	return c.OpenFGADatastore.ReadStartingWithUser(queryCtx, store, opts, options)
}
