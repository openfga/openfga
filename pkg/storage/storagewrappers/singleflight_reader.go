package storagewrappers

import (
	"context"
	"errors"
	"fmt"

	"golang.org/x/sync/singleflight"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/internal/concurrency"
	"github.com/openfga/openfga/pkg/storage"
	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/adapter/ast"
)

var (
	// ErrLeaderCanceled wraps context.Canceled so callers checking for cancellation still match.
	errLeaderCanceled = fmt.Errorf("shared Solve canceled by its leader: %w", context.Canceled)

	_ storage.RelationshipTupleReader = (*SingleflightTupleReader)(nil)
)

// SingleflightTupleReader makes concurrent identical Solve calls run once and share their result.
// Use one per request, so only calls within the same request are shared.
type SingleflightTupleReader struct {
	storage.RelationshipTupleReader
	group singleflight.Group
}

// NewSingleflightTupleReader returns a reader whose Solver shares calls made through it.
func NewSingleflightTupleReader(inner storage.RelationshipTupleReader) *SingleflightTupleReader {
	return &SingleflightTupleReader{RelationshipTupleReader: inner}
}

// Solver see [storage.RelationshipTupleReader].Solver.
func (r *SingleflightTupleReader) Solver(consistency openfgav1.ConsistencyPreference) adapter.Solver {
	inner := r.RelationshipTupleReader.Solver(consistency)
	if inner == nil {
		return nil
	}
	return &sfSolver{inner: inner, group: &r.group}
}

type sfSolver struct {
	inner adapter.Solver
	group *singleflight.Group
}

// sfResult is shared by every caller of a flight, so its rows are read-only.
type sfResult struct {
	allowed bool
	rows    []adapter.TupleRow
}

func (s *sfSolver) Solve(
	ctx context.Context,
	storeID string,
	subp ast.Subproblem,
	subjectID string,
	objectIDs ...string,
) (bool, []adapter.TupleRow, error) {
	if err := ctx.Err(); err != nil {
		return false, nil, err
	}
	key := adapter.SolveKey(storeID, subp, subjectID, objectIDs...).String()

	for {
		// Only the leader's fn runs, so it solves under the leader's ctx.
		ch := s.group.DoChan(key, func() (_ any, err error) {
			// DoChan re-panics on its own goroutine, which would crash the process.
			defer concurrency.RecoverFromPanic(&err)

			allowed, rows, err := s.inner.Solve(ctx, storeID, subp, subjectID, objectIDs...)
			if err != nil {
				// Lets other callers tell the leader's cancellation apart from their own and retry.
				if errors.Is(ctx.Err(), context.Canceled) {
					return nil, errLeaderCanceled
				}
				return nil, err
			}
			return sfResult{allowed: allowed, rows: rows}, nil
		})

		select {
		case res := <-ch:
			if err := ctx.Err(); err != nil {
				return false, nil, err
			}
			// The leader was cancelled (e.g. its branch short-circuited), but this caller still
			// needs the result, so retry.
			if errors.Is(res.Err, errLeaderCanceled) {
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
