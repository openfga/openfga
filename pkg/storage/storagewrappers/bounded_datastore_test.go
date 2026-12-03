package storagewrappers

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"golang.org/x/sync/errgroup"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/internal/mocks"
	"github.com/openfga/openfga/internal/utils/apimethod"
	"github.com/openfga/openfga/pkg/storage"
	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/adapter/ast"
	"github.com/openfga/openfga/pkg/storage/memory"
	"github.com/openfga/openfga/pkg/tuple"
)

func TestCountingTupleIteratorIsOrdered(t *testing.T) {
	inner := storage.NewStaticTupleIterator([]*openfgav1.Tuple{})
	iter := &countingTupleIterator{TupleIterator: inner}
	defer iter.Stop()
	require.True(t, iter.IsOrdered())
}

func TestBoundedWrapper(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t)
	})
	store := ulid.Make().String()
	slowBackend := mocks.NewMockSlowDataStorage(memory.New(), time.Second)

	err := slowBackend.Write(context.Background(), store, []*openfgav1.TupleKeyWithoutCondition{}, []*openfgav1.TupleKey{
		tuple.NewTupleKey("obj:1", "viewer", "group:1#member"),
	})
	require.NoError(t, err)

	t.Run("normal case", func(t *testing.T) {
		// Create a limited tuple reader that allows 1 concurrent read a time.
		limitedTupleReader := NewBoundedTupleReader(slowBackend, &Operation{Method: apimethod.Check, Concurrency: 1, ThrottleThreshold: 2, ThrottleDuration: 500 * time.Millisecond, ThrottlingEnabled: true})

		// Do reads from 4 goroutines - each should be run serially. Should be >4 seconds.
		const numRoutine = 4

		var wg errgroup.Group

		start := time.Now()

		ctx := context.Background()

		wg.Go(func() error {
			_, err := limitedTupleReader.ReadUserTuple(context.Background(), store, storage.ReadUserTupleFilter{Object: "obj:1", Relation: "viewer", User: "group:1#member"}, storage.ReadUserTupleOptions{})
			return err
		})

		wg.Go(func() error {
			itr, err := limitedTupleReader.ReadUsersetTuples(context.Background(), store, storage.ReadUsersetTuplesFilter{
				Object:   "obj:1",
				Relation: "viewer",
			}, storage.ReadUsersetTuplesOptions{})
			if err != nil {
				return err
			}
			_, err = itr.Next(ctx)
			return err
		})

		wg.Go(func() error {
			itr, err := limitedTupleReader.Read(context.Background(), store, storage.ReadFilter{}, storage.ReadOptions{})
			if err != nil {
				return err
			}
			_, err = itr.Next(ctx)
			return err
		})

		wg.Go(func() error {
			itr, err := limitedTupleReader.ReadStartingWithUser(
				context.Background(),
				store,
				storage.ReadStartingWithUserFilter{
					ObjectType: "obj",
					Relation:   "viewer",
					UserFilter: []*openfgav1.ObjectRelation{
						{
							Object:   "group:1",
							Relation: "member",
						},
					}}, storage.ReadStartingWithUserOptions{})
			if err != nil {
				return err
			}
			_, err = itr.Next(ctx)
			return err
		})

		err = wg.Wait()
		require.NoError(t, err)

		end := time.Now()

		require.GreaterOrEqual(t, end.Sub(start), numRoutine*time.Second+1) // 2 throttles should add a full second
		require.Equal(t, uint32(4), limitedTupleReader.GetMetadata().DatastoreQueryCount)
		require.Equal(t, uint64(4), limitedTupleReader.GetMetadata().DatastoreItemCount)
		require.True(t, limitedTupleReader.GetMetadata().WasThrottled)
	})

	t.Run("ctx cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		// Create a limited tuple reader that allows 1 concurrent read a time.
		limitedTupleReader := NewBoundedTupleReader(slowBackend, &Operation{Method: apimethod.Check, Concurrency: 1, ThrottleThreshold: 2, ThrottleDuration: 500 * time.Millisecond, ThrottlingEnabled: true})

		var wg errgroup.Group

		wg.Go(func() error {
			_, err := limitedTupleReader.ReadUserTuple(ctx, store, storage.ReadUserTupleFilter{Object: "obj:1", Relation: "viewer", User: "group:1#member"}, storage.ReadUserTupleOptions{})
			return err
		})

		wg.Go(func() error {
			_, err := limitedTupleReader.Read(ctx, store, storage.ReadFilter{}, storage.ReadOptions{})
			return err
		})

		err = wg.Wait()
		require.NoError(t, err)

		wg.Go(func() error {
			_, err := limitedTupleReader.Read(ctx, store, storage.ReadFilter{}, storage.ReadOptions{})
			return err
		})

		wg.Go(func() error {
			_, err := limitedTupleReader.Read(ctx, store, storage.ReadFilter{}, storage.ReadOptions{})
			return err
		})

		wg.Go(func() error {
			_, err := limitedTupleReader.Read(ctx, store, storage.ReadFilter{}, storage.ReadOptions{})
			return err
		})

		wg.Go(func() error {
			_, err := limitedTupleReader.Read(ctx, store, storage.ReadFilter{}, storage.ReadOptions{})
			return err
		})

		wg.Go(func() error {
			_, err := limitedTupleReader.Read(ctx, store, storage.ReadFilter{}, storage.ReadOptions{})
			return err
		})

		wg.Go(func() error {
			_, err := limitedTupleReader.Read(ctx, store, storage.ReadFilter{}, storage.ReadOptions{})
			return err
		})

		// trigger cancellation
		cancel()
		err = wg.Wait()
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestBoundedConcurrencyWrapper_Exits_Early_If_Context_Error(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t)
	})

	mockController := gomock.NewController(t)
	defer mockController.Finish()
	mockDatastore := mocks.NewMockOpenFGADatastore(mockController)
	// concurrency set to zero to allow zero calls to go through
	dut := NewBoundedTupleReader(mockDatastore, &Operation{Concurrency: 0, Method: apimethod.Check})

	var testCases = map[string]struct {
		requestFunc func(ctx context.Context) (any, error)
	}{
		`read`: {
			requestFunc: func(ctx context.Context) (any, error) {
				return dut.Read(ctx, ulid.Make().String(), storage.ReadFilter{}, storage.ReadOptions{})
			},
		},
		`read_user_tuple`: {
			requestFunc: func(ctx context.Context) (any, error) {
				return dut.ReadUserTuple(ctx, ulid.Make().String(), storage.ReadUserTupleFilter{}, storage.ReadUserTupleOptions{})
			},
		},
		`read_userset_tuples`: {
			requestFunc: func(ctx context.Context) (any, error) {
				return dut.ReadUsersetTuples(ctx, ulid.Make().String(), storage.ReadUsersetTuplesFilter{}, storage.ReadUsersetTuplesOptions{})
			},
		},
		`read_starting_with_user`: {
			requestFunc: func(ctx context.Context) (any, error) {
				return dut.ReadStartingWithUser(ctx, ulid.Make().String(), storage.ReadStartingWithUserFilter{}, storage.ReadStartingWithUserOptions{})
			},
		},
	}

	for testName, test := range testCases {
		t.Run(testName, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			resp, err := test.requestFunc(ctx)
			require.ErrorIs(t, err, context.Canceled)
			require.Nil(t, resp)
		})
	}
}

// fakeResolver is an adapter.Resolver that returns preconfigured results and records that it ran.
type fakeResolver struct {
	allowed bool
	rows    []adapter.TupleRow
	err     error
	called  bool
}

func (r *fakeResolver) Resolve(context.Context, string, ast.Subproblem, string, ...string) (bool, []adapter.TupleRow, error) {
	r.called = true
	return r.allowed, r.rows, r.err
}

func TestBoundedTupleReaderResolver(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	t.Run("returns nil when the delegate returns nil", func(t *testing.T) {
		ds := mocks.NewMockOpenFGADatastore(ctrl)
		ds.EXPECT().Resolver(openfgav1.ConsistencyPreference_UNSPECIFIED).Return(nil)
		b := NewBoundedTupleReader(ds, &Operation{Method: apimethod.Check, Concurrency: 1})
		require.Nil(t, b.Resolver(openfgav1.ConsistencyPreference_UNSPECIFIED))
	})

	t.Run("wraps a non-nil delegate Resolver", func(t *testing.T) {
		ds := mocks.NewMockOpenFGADatastore(ctrl)
		inner := &fakeResolver{}
		ds.EXPECT().Resolver(openfgav1.ConsistencyPreference_UNSPECIFIED).Return(inner)
		b := NewBoundedTupleReader(ds, &Operation{Method: apimethod.Check, Concurrency: 1})

		got := b.Resolver(openfgav1.ConsistencyPreference_UNSPECIFIED)
		br, ok := got.(*boundedResolver)
		require.True(t, ok)
		require.Same(t, inner, br.Resolver)
		require.Same(t, b, br.BoundedTupleReader)
	})
}

func TestBoundedResolverResolve(t *testing.T) {
	ctx := context.Background()

	t.Run("releases the slot when resolve returns", func(t *testing.T) {
		b := NewBoundedTupleReader(memory.New(), &Operation{Method: apimethod.Check, Concurrency: 1})
		inner := &fakeResolver{allowed: true}
		r := &boundedResolver{b, inner}

		allowed, _, err := r.Resolve(ctx, "store", ast.Subproblem{}, "anne", "1")
		require.NoError(t, err)
		require.True(t, allowed)
		require.True(t, inner.called)
		require.Empty(t, b.limiter, "slot released after Resolve returns")
	})

	t.Run("delegate error releases the slot", func(t *testing.T) {
		wantErr := errors.New("boom")
		b := NewBoundedTupleReader(memory.New(), &Operation{Method: apimethod.Check, Concurrency: 1})
		r := &boundedResolver{b, &fakeResolver{err: wantErr}}

		_, _, err := r.Resolve(ctx, "store", ast.Subproblem{}, "anne", "1")
		require.ErrorIs(t, err, wantErr)
		require.Empty(t, b.limiter, "slot released on error")
	})

	t.Run("cancelled context returns error and holds no slot", func(t *testing.T) {
		// Concurrency 0 makes the limiter send block, so only ctx.Done() is ready.
		b := NewBoundedTupleReader(memory.New(), &Operation{Method: apimethod.Check, Concurrency: 0})
		inner := &fakeResolver{}
		r := &boundedResolver{b, inner}
		cctx, cancel := context.WithCancel(ctx)
		cancel()

		_, _, err := r.Resolve(cctx, "store", ast.Subproblem{}, "anne", "1")
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, inner.called, "delegate not reached when the slot can't be acquired")
		require.Empty(t, b.limiter)
	})
}

func TestBoundedResolverCountsItems(t *testing.T) {
	b := NewBoundedTupleReader(memory.New(), &Operation{Method: apimethod.Check, Concurrency: 1})
	rows := []adapter.TupleRow{{ObjectID: "1"}, {ObjectID: "2"}, {ObjectID: "3"}}
	r := &boundedResolver{b, &fakeResolver{rows: rows}}

	_, _, err := r.Resolve(context.Background(), "store", ast.Subproblem{}, "anne", "1")
	require.NoError(t, err)

	require.Equal(t, uint64(3), b.GetMetadata().DatastoreItemCount)
}

// panickingResolver panics on its first Resolve and succeeds afterwards.
type panickingResolver struct{ calls atomic.Int32 }

func (r *panickingResolver) Resolve(context.Context, string, ast.Subproblem, string, ...string) (bool, []adapter.TupleRow, error) {
	if r.calls.Add(1) == 1 {
		panic("boom")
	}
	return true, nil, nil
}

func TestBoundedResolverReleasesSlotOnPanic(t *testing.T) {
	ds := mocks.NewMockOpenFGADatastore(gomock.NewController(t))
	ds.EXPECT().Resolver(gomock.Any()).Return(&panickingResolver{}).AnyTimes()
	r := NewBoundedTupleReader(ds, &Operation{Method: apimethod.Check, Concurrency: 1}).
		Resolver(openfgav1.ConsistencyPreference_UNSPECIFIED)

	require.PanicsWithValue(t, "boom", func() { _, _, _ = r.Resolve(context.Background(), "store", ast.Subproblem{}, "anne", "1") })

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, _, err := r.Resolve(ctx, "store", ast.Subproblem{}, "anne", "1")
	require.NoError(t, err, "the only slot must be free again")
}
