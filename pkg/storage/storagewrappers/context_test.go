package storagewrappers

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/internal/mocks"
	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/adapter/ast"
)

// recordingSolver is an adapter.Solver that records the context passed to Solve.
type recordingSolver struct {
	ctx  context.Context
	rows []adapter.TupleRow
	err  error
	// during runs inside Solve, before it returns.
	during func()
}

func (r *recordingSolver) Solve(ctx context.Context, _ string, _ ast.Subproblem, _ string, _ ...string) (bool, []adapter.TupleRow, error) {
	r.ctx = ctx
	if r.during != nil {
		r.during()
	}
	return len(r.rows) > 0, r.rows, r.err
}

func TestContextTracerWrapperSolver(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	t.Run("returns nil when the delegate returns nil", func(t *testing.T) {
		ds := mocks.NewMockOpenFGADatastore(ctrl)
		ds.EXPECT().Solver(openfgav1.ConsistencyPreference_UNSPECIFIED).Return(nil)
		w := NewContextWrapper(ds)
		require.Nil(t, w.Solver(openfgav1.ConsistencyPreference_UNSPECIFIED))
	})

	t.Run("wraps a non-nil delegate Solver", func(t *testing.T) {
		ds := mocks.NewMockOpenFGADatastore(ctrl)
		inner := &recordingSolver{}
		ds.EXPECT().Solver(openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY).Return(inner)
		w := NewContextWrapper(ds)

		got := w.Solver(openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY)
		cr, ok := got.(*contextSolver)
		require.True(t, ok)
		require.Same(t, inner, cr.Solver)
	})
}

func TestContextSolverSolve(t *testing.T) {
	t.Run("passes results and errors through", func(t *testing.T) {
		rows := []adapter.TupleRow{{ObjectID: "1"}}
		r := &contextSolver{Solver: &recordingSolver{rows: rows}}
		ok, got, err := r.Solve(context.Background(), "store", ast.Subproblem{}, "user:a")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, rows, got)

		wantErr := errors.New("boom")
		r = &contextSolver{Solver: &recordingSolver{err: wantErr}}
		_, _, err = r.Solve(context.Background(), "store", ast.Subproblem{}, "user:a")
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("no request deadline means no solve deadline", func(t *testing.T) {
		inner := &recordingSolver{}
		r := &contextSolver{Solver: inner}

		_, _, err := r.Solve(context.Background(), "store", ast.Subproblem{}, "user:a")
		require.NoError(t, err)
		_, ok := inner.ctx.Deadline()
		require.False(t, ok)
	})

	t.Run("request deadline is honored", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		want, _ := ctx.Deadline()

		inner := &recordingSolver{}
		inner.during = func() {
			select {
			case <-inner.ctx.Done():
			case <-time.After(time.Second):
				t.Error("solve context was not cancelled at the request deadline")
			}
		}
		r := &contextSolver{Solver: inner}

		_, _, err := r.Solve(ctx, "store", ast.Subproblem{}, "user:a")
		require.NoError(t, err)

		got, ok := inner.ctx.Deadline()
		require.True(t, ok)
		require.Equal(t, want, got)
		require.ErrorIs(t, inner.ctx.Err(), context.DeadlineExceeded)
	})

	t.Run("request cancellation is ignored", func(t *testing.T) {
		for name, newCtx := range map[string]func() (context.Context, context.CancelFunc){
			"without deadline": func() (context.Context, context.CancelFunc) {
				return context.WithCancel(context.Background())
			},
			"with deadline": func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), time.Minute)
			},
		} {
			t.Run(name, func(t *testing.T) {
				ctx, cancel := newCtx()
				defer cancel()

				inner := &recordingSolver{}
				var errDuring error
				inner.during = func() {
					cancel()
					errDuring = inner.ctx.Err()
				}
				r := &contextSolver{Solver: inner}

				_, _, err := r.Solve(ctx, "store", ast.Subproblem{}, "user:a")
				require.NoError(t, err)
				require.NoError(t, errDuring)
			})
		}
	})

	t.Run("solve context is released after Solve returns", func(t *testing.T) {
		inner := &recordingSolver{}
		r := &contextSolver{Solver: inner}

		_, _, err := r.Solve(context.Background(), "store", ast.Subproblem{}, "user:a")
		require.NoError(t, err)
		require.ErrorIs(t, inner.ctx.Err(), context.Canceled)
	})

	t.Run("context values are preserved", func(t *testing.T) {
		type key struct{}
		inner := &recordingSolver{}
		r := &contextSolver{Solver: inner}

		ctx := context.WithValue(context.Background(), key{}, "v")
		_, _, err := r.Solve(ctx, "store", ast.Subproblem{}, "user:a")
		require.NoError(t, err)
		require.Equal(t, "v", inner.ctx.Value(key{}))
	})
}
