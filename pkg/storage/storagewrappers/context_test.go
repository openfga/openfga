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

// recordingResolver is an adapter.Solver that records the context passed to Solve.
type recordingResolver struct {
	ctx  context.Context
	rows []adapter.TupleRow
	err  error
	// during runs inside Resolve, before it returns.
	during func()
}

func (r *recordingResolver) Solve(ctx context.Context, _ string, _ ast.Subproblem, _ string, _ ...string) (bool, []adapter.TupleRow, error) {
	r.ctx = ctx
	if r.during != nil {
		r.during()
	}
	return len(r.rows) > 0, r.rows, r.err
}

func TestContextTracerWrapperResolver(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	t.Run("returns nil when the delegate returns nil", func(t *testing.T) {
		ds := mocks.NewMockOpenFGADatastore(ctrl)
		ds.EXPECT().Resolver(openfgav1.ConsistencyPreference_UNSPECIFIED).Return(nil)
		w := NewContextWrapper(ds)
		require.Nil(t, w.Resolver(openfgav1.ConsistencyPreference_UNSPECIFIED))
	})

	t.Run("wraps a non-nil delegate Resolver", func(t *testing.T) {
		ds := mocks.NewMockOpenFGADatastore(ctrl)
		inner := &recordingResolver{}
		ds.EXPECT().Resolver(openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY).Return(inner)
		w := NewContextWrapper(ds)

		got := w.Resolver(openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY)
		cr, ok := got.(*contextResolver)
		require.True(t, ok)
		require.Same(t, inner, cr.Solver)
	})
}

func TestContextResolverResolve(t *testing.T) {
	t.Run("passes results and errors through", func(t *testing.T) {
		rows := []adapter.TupleRow{{ObjectID: "1"}}
		r := &contextResolver{Solver: &recordingResolver{rows: rows}}
		ok, got, err := r.Solve(context.Background(), "store", ast.Subproblem{}, "user:a")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, rows, got)

		wantErr := errors.New("boom")
		r = &contextResolver{Solver: &recordingResolver{err: wantErr}}
		_, _, err = r.Solve(context.Background(), "store", ast.Subproblem{}, "user:a")
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("no request deadline means no resolve deadline", func(t *testing.T) {
		inner := &recordingResolver{}
		r := &contextResolver{Solver: inner}

		_, _, err := r.Solve(context.Background(), "store", ast.Subproblem{}, "user:a")
		require.NoError(t, err)
		_, ok := inner.ctx.Deadline()
		require.False(t, ok)
	})

	t.Run("request deadline is honored", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		want, _ := ctx.Deadline()

		inner := &recordingResolver{}
		inner.during = func() {
			select {
			case <-inner.ctx.Done():
			case <-time.After(time.Second):
				t.Error("resolve context was not cancelled at the request deadline")
			}
		}
		r := &contextResolver{Solver: inner}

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

				inner := &recordingResolver{}
				var errDuring error
				inner.during = func() {
					cancel()
					errDuring = inner.ctx.Err()
				}
				r := &contextResolver{Solver: inner}

				_, _, err := r.Solve(ctx, "store", ast.Subproblem{}, "user:a")
				require.NoError(t, err)
				require.NoError(t, errDuring)
			})
		}
	})

	t.Run("resolve context is released after Resolve returns", func(t *testing.T) {
		inner := &recordingResolver{}
		r := &contextResolver{Solver: inner}

		_, _, err := r.Solve(context.Background(), "store", ast.Subproblem{}, "user:a")
		require.NoError(t, err)
		require.ErrorIs(t, inner.ctx.Err(), context.Canceled)
	})

	t.Run("context values are preserved", func(t *testing.T) {
		type key struct{}
		inner := &recordingResolver{}
		r := &contextResolver{Solver: inner}

		ctx := context.WithValue(context.Background(), key{}, "v")
		_, _, err := r.Solve(ctx, "store", ast.Subproblem{}, "user:a")
		require.NoError(t, err)
		require.Equal(t, "v", inner.ctx.Value(key{}))
	})
}
