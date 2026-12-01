package storagewrappers

import (
	"context"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sync/singleflight"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/pkg/server/config"
	"github.com/openfga/openfga/pkg/storage"
	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/adapter/query"
)

var (
	// ErrSharedTimeout wraps context.DeadlineExceeded so callers checking for timeouts still match.
	errSharedTimeout = fmt.Errorf("shared Querier statement timed out: %w", context.DeadlineExceeded)
	// ErrLeaderCanceled wraps context.Canceled so callers checking for cancellation still match.
	errLeaderCanceled = fmt.Errorf("shared Querier statement canceled by its leader: %w", context.Canceled)

	_ storage.RelationshipTupleReader = (*SingleflightTupleReader)(nil)
)

// SingleflightTupleReader makes concurrent identical Querier statements execute once, and
// buffer + share their rows.
type SingleflightTupleReader struct {
	storage.RelationshipTupleReader
	group          *singleflight.Group
	requestTimeout time.Duration
}

// NewSingleflightTupleReader returns a reader whose Querier shares statements through group.
// `requestTimeout` <= 0 uses [config.DefaultRequestTimeout].
func NewSingleflightTupleReader(
	inner storage.RelationshipTupleReader,
	group *singleflight.Group,
	requestTimeout time.Duration,
) *SingleflightTupleReader {
	if requestTimeout <= 0 {
		requestTimeout = config.DefaultRequestTimeout
	}
	return &SingleflightTupleReader{
		RelationshipTupleReader: inner,
		group:                   group,
		requestTimeout:          requestTimeout,
	}
}

// Querier see [storage.RelationshipTupleReader].Querier.
func (r *SingleflightTupleReader) Querier(consistency openfgav1.ConsistencyPreference) adapter.Querier {
	inner := r.RelationshipTupleReader.Querier(consistency)
	// Don't use singleflight for HIGHER_CONSISTENCY since an in-flight query may miss a write
	// this request should see.
	if inner == nil || consistency == openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY {
		return inner
	}
	return &sfQuerier{inner: inner, group: r.group, requestTimeout: r.requestTimeout}
}

type sfQuerier struct {
	inner          adapter.Querier
	group          *singleflight.Group
	requestTimeout time.Duration
}

func (q *sfQuerier) Execute(ctx context.Context, stmt *query.Statement) (adapter.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// We need to know the column count to buffer. If unset, skip singleflight.
	if len(stmt.Select.Columns) == 0 {
		return q.inner.Execute(ctx, stmt)
	}

	key, err := stmt.Key()
	if err != nil {
		return q.inner.Execute(ctx, stmt)
	}

	for {
		ch := q.group.DoChan(key, func() (any, error) {
			// Set timeout, run query, buffer results, and return an adapter.StaticRows.
			return q.load(ctx, stmt)
		})

		select {
		case res := <-ch:
			// If the singleflight fn ended because of a cancellation/deadline, but this caller's
			// ctx is still live, retry the singleflight fn.
			if (errors.Is(res.Err, errSharedTimeout) || errors.Is(res.Err, errLeaderCanceled)) && ctx.Err() == nil {
				continue
			}
			if res.Err != nil {
				return nil, res.Err
			}
			// Each caller copies the StaticRows, so it gets its own cursor over the shared rows.
			rows, ok := res.Val.(adapter.StaticRows)
			if !ok {
				return nil, fmt.Errorf("singleflight: unexpected result type %T", res.Val)
			}
			return &rows, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// load runs with its own deadline instead of the leader's. The leader's cancellation is forwarded;
// whether it reaches the datastore is up to the layers below (see ContextTracerWrapper).
func (q *sfQuerier) load(ctx context.Context, stmt *query.Statement) (rows adapter.StaticRows, err error) {
	// DoChan re-panics on its own goroutine, which would crash the process.
	defer func() {
		if p := recover(); p != nil {
			rows, err = adapter.StaticRows{}, fmt.Errorf("singleflight: Querier panicked: %v", p)
		}
	}()

	// A derived context cannot outlive its parent's deadline, so remove deadline/cancellation and add our own.
	qctx := context.WithoutCancel(ctx)
	var cancel context.CancelFunc
	if deadline, ok := ctx.Deadline(); ok {
		// The floor keeps a nearly expired leader from cutting the statement short for its followers.
		qctx, cancel = context.WithTimeout(qctx, max(time.Until(deadline), q.requestTimeout/2))
	} else {
		// No deadline: a timeout would only be retried by this same caller, without end.
		qctx, cancel = context.WithCancel(qctx)
	}
	defer cancel()
	// ContextTracerWrapper determines if cancellation should propagate to the datastore.
	// Check for parent cancellation since we removed it, and cancel qctx if parent is cancelled.
	stop := context.AfterFunc(ctx, func() {
		if errors.Is(ctx.Err(), context.Canceled) {
			cancel()
		}
	})
	defer stop()

	r, err := q.inner.Execute(qctx, stmt)
	if err == nil {
		rows, err = staticRows(r, len(stmt.Select.Columns))
	}
	if err != nil {
		// qctx.Err says why qctx ended; drivers wrap context errors inconsistently.
		switch {
		case errors.Is(qctx.Err(), context.DeadlineExceeded):
			return adapter.StaticRows{}, errSharedTimeout
		case errors.Is(qctx.Err(), context.Canceled):
			return adapter.StaticRows{}, errLeaderCanceled
		}
	}
	return rows, err
}

// staticRows returns rows as a StaticRows, buffering it unless it already is one.
func staticRows(rows adapter.Rows, cols int) (adapter.StaticRows, error) {
	if s, ok := rows.(*adapter.StaticRows); ok {
		return *s, nil
	}
	data, err := adapter.BufferRows(rows, cols)
	if err != nil {
		return adapter.StaticRows{}, err
	}
	return *adapter.NewStaticRows(data), nil
}
