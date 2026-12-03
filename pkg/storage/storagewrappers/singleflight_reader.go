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
	"github.com/openfga/openfga/pkg/storage/adapter/ast"
)

var (
	// ErrSharedTimeout wraps context.DeadlineExceeded so callers checking for timeouts still match.
	errSharedTimeout = fmt.Errorf("shared Resolve timed out: %w", context.DeadlineExceeded)
	// ErrLeaderCanceled wraps context.Canceled so callers checking for cancellation still match.
	errLeaderCanceled = fmt.Errorf("shared Resolve canceled by its leader: %w", context.Canceled)

	_ storage.RelationshipTupleReader = (*SingleflightTupleReader)(nil)
)

// SingleflightTupleReader makes concurrent identical Resolve calls run once and share their result.
type SingleflightTupleReader struct {
	storage.RelationshipTupleReader
	group          *singleflight.Group
	requestTimeout time.Duration
}

// NewSingleflightTupleReader returns a reader whose Resolver shares calls through group.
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

// Resolver see [storage.RelationshipTupleReader].Resolver.
func (r *SingleflightTupleReader) Resolver(consistency openfgav1.ConsistencyPreference) adapter.Resolver {
	inner := r.RelationshipTupleReader.Resolver(consistency)
	// Don't use singleflight for HIGHER_CONSISTENCY since an in-flight query may miss a write
	// this request should see.
	if inner == nil || consistency == openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY {
		return inner
	}
	return &sfResolver{inner: inner, group: r.group, requestTimeout: r.requestTimeout}
}

type sfResolver struct {
	inner          adapter.Resolver
	group          *singleflight.Group
	requestTimeout time.Duration
}

// sfResult is shared by every caller of a flight, so its rows are read-only.
type sfResult struct {
	allowed bool
	rows    []adapter.TupleRow
}

func (r *sfResolver) Resolve(
	ctx context.Context,
	storeID string,
	subp ast.Subproblem,
	subjectID string,
	objectIDs ...string,
) (bool, []adapter.TupleRow, error) {
	if err := ctx.Err(); err != nil {
		return false, nil, err
	}
	key := adapter.ResolveKey(storeID, subp, subjectID, objectIDs...)

	for {
		ch := r.group.DoChan(key, func() (any, error) {
			return r.resolveWithOwnDeadline(ctx, storeID, subp, subjectID, objectIDs)
		})

		select {
		case res := <-ch:
			// If the singleflight fn ended because of a cancellation/deadline, but this caller's
			// ctx is still live, retry the singleflight fn.
			if (errors.Is(res.Err, errSharedTimeout) || errors.Is(res.Err, errLeaderCanceled)) && ctx.Err() == nil {
				continue
			}
			if res.Err != nil {
				return false, nil, res.Err
			}
			out := res.Val.(sfResult)
			// Callers share the backing array; clip cap so an append copies instead of writing into it.
			return out.allowed, out.rows[:len(out.rows):len(out.rows)], nil
		case <-ctx.Done():
			return false, nil, ctx.Err()
		}
	}
}

// resolveWithOwnDeadline calls r.inner.Resolve with a minimum time budget, so a ctx near its
// deadline doesn't cut the call short for other callers waiting on its result. Canceling ctx
// still cancels the call. If the call's own context ends, it returns errSharedTimeout or
// errLeaderCanceled so other callers can retry.
func (r *sfResolver) resolveWithOwnDeadline(
	ctx context.Context,
	storeID string,
	subp ast.Subproblem,
	subjectID string,
	objectIDs []string,
) (res sfResult, err error) {
	// DoChan re-panics on its own goroutine, which would crash the process.
	defer func() {
		if p := recover(); p != nil {
			res, err = sfResult{}, fmt.Errorf("singleflight: Resolver panicked: %v", p)
		}
	}()

	// A derived context cannot outlive its parent's deadline, so remove deadline/cancellation and add our own.
	rctx := context.WithoutCancel(ctx)
	var cancel context.CancelFunc
	if deadline, ok := ctx.Deadline(); ok {
		// The floor keeps a nearly expired leader from cutting the call short for its followers.
		rctx, cancel = context.WithTimeout(rctx, max(time.Until(deadline), r.requestTimeout/2))
	} else {
		rctx, cancel = context.WithCancel(rctx)
	}
	defer cancel()
	// Check for parent cancellation since we removed it, and cancel rctx if parent is cancelled.
	// ContextTracerWrapper will determine if cancellation should reach the datastore.
	stop := context.AfterFunc(ctx, func() {
		if errors.Is(ctx.Err(), context.Canceled) {
			cancel()
		}
	})
	defer stop()

	allowed, rows, err := r.inner.Resolve(rctx, storeID, subp, subjectID, objectIDs...)
	if err != nil {
		switch {
		case errors.Is(rctx.Err(), context.DeadlineExceeded):
			return sfResult{}, errSharedTimeout
		case errors.Is(rctx.Err(), context.Canceled):
			return sfResult{}, errLeaderCanceled
		}
		return sfResult{}, err
	}
	return sfResult{allowed: allowed, rows: rows}, nil
}
