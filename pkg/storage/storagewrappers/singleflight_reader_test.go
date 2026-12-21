package storagewrappers

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/internal/mocks"
	"github.com/openfga/openfga/internal/utils/apimethod"
	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/adapter/ast"
)

// sfInner is a Solver whose Solve calls run, after recording the call.
type sfInner struct {
	calls   atomic.Int32
	started chan context.Context // receives each call's ctx
	run     func(ctx context.Context, call int32) ([]adapter.TupleRow, error)
}

func newSFInner(run func(ctx context.Context, call int32) ([]adapter.TupleRow, error)) *sfInner {
	return &sfInner{started: make(chan context.Context, 16), run: run}
}

func (r *sfInner) Solve(ctx context.Context, _ string, _ ast.Subproblem, _ string, _ ...string) (bool, []adapter.TupleRow, error) {
	n := r.calls.Add(1)
	r.started <- ctx
	rows, err := r.run(ctx, n)
	return len(rows) > 0, rows, err
}

func tupleRows(ids ...string) []adapter.TupleRow {
	rows := make([]adapter.TupleRow, len(ids))
	for i, id := range ids {
		rows[i] = adapter.TupleRow{ObjectID: id}
	}
	return rows
}

// blockUntil returns rows for ids once release is closed, or the ctx error if ctx ends first.
func blockUntil(release <-chan struct{}, ids ...string) func(context.Context, int32) ([]adapter.TupleRow, error) {
	return func(ctx context.Context, _ int32) ([]adapter.TupleRow, error) {
		select {
		case <-release:
			return tupleRows(ids...), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// waitingCtx closes waiting the first time Done is called. Solve first calls Done when it
// waits for its flight, so a closed waiting means the caller has joined one.
type waitingCtx struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func newWaitingCtx(parent context.Context) *waitingCtx {
	return &waitingCtx{Context: parent, waiting: make(chan struct{})}
}

func (c *waitingCtx) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func newSFReader(t *testing.T, inner adapter.Solver) *SingleflightTupleReader {
	t.Helper()
	ds := mocks.NewMockRelationshipTupleReader(gomock.NewController(t))
	ds.EXPECT().Solver(gomock.Any()).Return(inner).AnyTimes()
	return NewSingleflightTupleReader(ds)
}

var sfSub = ast.Subproblem{
	ObjectType:     "document",
	ObjectRelation: "viewer",
	Weight:         1,
	Rewrite:        []ast.RewriteNode{{Kind: ast.RewriteThis, SubjectType: "user"}},
}

type callResult struct {
	ids  []string
	rows []adapter.TupleRow
	err  error
}

func solve(ctx context.Context, r adapter.Solver, objectID string) callResult {
	_, rows, err := r.Solve(ctx, "store", sfSub, "anne", objectID)
	res := callResult{rows: rows, err: err}
	for _, row := range rows {
		res.ids = append(res.ids, row.ObjectID)
	}
	return res
}

func goSolve(ctx context.Context, r adapter.Solver, objectID string) <-chan callResult {
	ch := make(chan callResult, 1)
	go func() { ch <- solve(ctx, r, objectID) }()
	return ch
}

// joinFollower starts a caller for "x" and returns once it waits on the in-flight call.
func joinFollower(t *testing.T, ctx context.Context, r adapter.Solver) <-chan callResult {
	t.Helper()
	w := newWaitingCtx(ctx)
	ch := goSolve(w, r, "x")
	select {
	case <-w.waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("follower did not join the in-flight call")
	}
	return ch
}

func receive(t *testing.T, ch <-chan callResult) callResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("caller did not return")
		return callResult{}
	}
}

var unspecified = openfgav1.ConsistencyPreference_UNSPECIFIED

func TestSingleflightSolverSharesConcurrentCalls(t *testing.T) {
	for _, consistency := range []openfgav1.ConsistencyPreference{
		unspecified,
		openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY,
	} {
		t.Run(consistency.String(), func(t *testing.T) {
			release := make(chan struct{})
			inner := newSFInner(blockUntil(release, "doc:1", "doc:2"))
			r := newSFReader(t, inner).Solver(consistency)

			results := []<-chan callResult{goSolve(context.Background(), r, "x")}
			<-inner.started
			for range 9 {
				results = append(results, joinFollower(t, context.Background(), r))
			}
			close(release)

			for _, ch := range results {
				res := receive(t, ch)
				require.NoError(t, res.err)
				require.Equal(t, []string{"doc:1", "doc:2"}, res.ids, "each caller gets every row")
			}
			require.EqualValues(t, 1, inner.calls.Load())
		})
	}
}

// Each reader has its own group, so separate requests never share calls.
func TestSingleflightSolverReadersDoNotShare(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(blockUntil(release, "doc:1"))

	a := goSolve(context.Background(), newSFReader(t, inner).Solver(unspecified), "x")
	b := goSolve(context.Background(), newSFReader(t, inner).Solver(unspecified), "x")
	<-inner.started
	<-inner.started
	close(release)

	require.NoError(t, receive(t, a).err)
	require.NoError(t, receive(t, b).err)
	require.EqualValues(t, 2, inner.calls.Load())
}

// Callers share the backing array, so an append by one must not write into it.
func TestSingleflightSolverSharedRowsAreClipped(t *testing.T) {
	inner := newSFInner(func(context.Context, int32) ([]adapter.TupleRow, error) {
		return append(make([]adapter.TupleRow, 0, 8), tupleRows("doc:1")...), nil
	})
	r := newSFReader(t, inner).Solver(unspecified)

	res := solve(context.Background(), r, "x")
	require.NoError(t, res.err)
	require.Equal(t, len(res.rows), cap(res.rows))
}

func TestSingleflightSolverDistinctCallsRunSeparately(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(blockUntil(release, "doc:1"))
	r := newSFReader(t, inner).Solver(unspecified)

	a := goSolve(context.Background(), r, "a")
	b := goSolve(context.Background(), r, "b")
	<-inner.started
	<-inner.started
	close(release)

	require.NoError(t, receive(t, a).err)
	require.NoError(t, receive(t, b).err)
	require.EqualValues(t, 2, inner.calls.Load())
}

func TestSingleflightSolverCancelledFollowerReturnsEarly(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(blockUntil(release, "doc:1"))
	r := newSFReader(t, inner).Solver(unspecified)

	leader := goSolve(context.Background(), r, "x")
	<-inner.started
	ctx, cancel := context.WithCancel(context.Background())
	follower := joinFollower(t, ctx, r)
	other := joinFollower(t, context.Background(), r)

	cancel()
	require.ErrorIs(t, receive(t, follower).err, context.Canceled)

	close(release)
	require.Equal(t, []string{"doc:1"}, receive(t, leader).ids)
	require.Equal(t, []string{"doc:1"}, receive(t, other).ids)
	require.EqualValues(t, 1, inner.calls.Load())
}

// Below a layer that ignores cancellation (ContextTracerWrapper when propagation is off), the
// call finishes and followers share it.
func TestSingleflightSolverCancelledLeaderShieldedBelow(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(func(context.Context, int32) ([]adapter.TupleRow, error) {
		<-release
		return tupleRows("doc:1"), nil
	})
	r := newSFReader(t, inner).Solver(unspecified)

	ctx, cancel := context.WithCancel(context.Background())
	leader := goSolve(ctx, r, "x")
	innerCtx := <-inner.started
	follower := joinFollower(t, context.Background(), r)

	cancel()
	require.ErrorIs(t, receive(t, leader).err, context.Canceled)
	require.ErrorIs(t, innerCtx.Err(), context.Canceled, "the call runs under the leader's ctx")

	close(release)
	res := receive(t, follower)
	require.NoError(t, res.err)
	require.Equal(t, []string{"doc:1"}, res.ids)
	require.EqualValues(t, 1, inner.calls.Load())
}

// When the cancellation reaches the datastore (propagation on), followers retry without it.
func TestSingleflightSolverCancelledLeaderHonoredBelow(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(blockUntil(release, "doc:1"))
	r := newSFReader(t, inner).Solver(unspecified)

	ctx, cancel := context.WithCancel(context.Background())
	leader := goSolve(ctx, r, "x")
	<-inner.started
	follower := joinFollower(t, context.Background(), r)

	cancel()
	require.ErrorIs(t, receive(t, leader).err, context.Canceled)
	select {
	case retryCtx := <-inner.started: // the follower leads a new flight
		require.NoError(t, retryCtx.Err())
	case <-time.After(5 * time.Second):
		t.Fatal("the follower did not retry")
	}

	close(release)
	res := receive(t, follower)
	require.NoError(t, res.err)
	require.Equal(t, []string{"doc:1"}, res.ids)
	require.EqualValues(t, 2, inner.calls.Load())
}

// A leader cancelled while waiting for a concurrency slot must not fail its followers.
func TestSingleflightSolverLeaderCancelledInBoundedWait(t *testing.T) {
	releaseHolder := make(chan struct{})
	inner := newSFInner(func(_ context.Context, call int32) ([]adapter.TupleRow, error) {
		if call == 1 {
			<-releaseHolder
		}
		return tupleRows("doc:1"), nil
	})
	ds := mocks.NewMockOpenFGADatastore(gomock.NewController(t))
	ds.EXPECT().Solver(gomock.Any()).Return(inner).AnyTimes()
	bounded := NewBoundedTupleReader(ds, &Operation{Method: apimethod.Check, Concurrency: 1})
	r := NewSingleflightTupleReader(bounded).Solver(unspecified)

	holder := goSolve(context.Background(), bounded.Solver(unspecified), "other")
	<-inner.started // holder has the only slot

	ctx, cancel := context.WithCancel(context.Background())
	leaderCtx := newWaitingCtx(ctx)
	leader := goSolve(leaderCtx, r, "x") // waits for the slot inside its flight
	select {
	case <-leaderCtx.waiting: // the leader has registered the flight
	case <-time.After(5 * time.Second):
		t.Fatal("leader did not start its flight")
	}
	follower := joinFollower(t, context.Background(), r)

	cancel()
	require.ErrorIs(t, receive(t, leader).err, context.Canceled)

	close(releaseHolder)
	require.NoError(t, receive(t, holder).err)
	res := receive(t, follower)
	require.NoError(t, res.err)
	require.Equal(t, []string{"doc:1"}, res.ids)
}

// Callers in a request share its deadline, so a flight that times out is not retried.
func TestSingleflightSolverSharedDeadlineIsNotRetried(t *testing.T) {
	inner := newSFInner(func(ctx context.Context, _ int32) ([]adapter.TupleRow, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	r := newSFReader(t, inner).Solver(unspecified)

	reqCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	leaderCtx, cancelLeader := context.WithCancel(reqCtx)
	defer cancelLeader()
	leader := goSolve(leaderCtx, r, "x")
	var innerCtx context.Context
	select {
	case innerCtx = <-inner.started:
	case <-reqCtx.Done():
		t.Fatal("leader did not start before the request deadline")
	}
	follower := joinFollower(t, reqCtx, r)

	reqDeadline, _ := reqCtx.Deadline()
	innerDeadline, ok := innerCtx.Deadline()
	require.True(t, ok)
	require.Equal(t, reqDeadline, innerDeadline, "the call has the request's deadline")

	require.ErrorIs(t, receive(t, leader).err, context.DeadlineExceeded)
	require.ErrorIs(t, receive(t, follower).err, context.DeadlineExceeded)
	require.EqualValues(t, 1, inner.calls.Load())
}

// expiringCtx reports DeadlineExceeded once expired is set, but its Done never fires, so a
// caller waiting on it can only take the result branch.
type expiringCtx struct {
	*waitingCtx
	expired atomic.Bool
}

func (c *expiringCtx) Done() <-chan struct{} {
	c.waitingCtx.Done()
	return nil
}

func (c *expiringCtx) Err() error {
	if c.expired.Load() {
		return context.DeadlineExceeded
	}
	return nil
}

// A caller whose own deadline passed as its leader was canceled returns its own error, so the
// timeout is still classified as one.
func TestSingleflightSolverReturnsOwnErrorOverLeaderCancel(t *testing.T) {
	inner := newSFInner(blockUntil(nil))
	r := newSFReader(t, inner).Solver(unspecified)

	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	leader := goSolve(leaderCtx, r, "x")
	<-inner.started

	ctx := &expiringCtx{waitingCtx: newWaitingCtx(context.Background())}
	follower := goSolve(ctx, r, "x")
	<-ctx.waiting
	ctx.expired.Store(true)
	cancelLeader()

	require.ErrorIs(t, receive(t, leader).err, context.Canceled)
	err := receive(t, follower).err
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotErrorIs(t, err, context.Canceled)
	require.EqualValues(t, 1, inner.calls.Load())
}

func TestSingleflightSolverSharesErrorsWithoutRetry(t *testing.T) {
	errBoom := errors.New("boom")
	release := make(chan struct{})
	inner := newSFInner(func(context.Context, int32) ([]adapter.TupleRow, error) {
		<-release
		return nil, errBoom
	})
	r := newSFReader(t, inner).Solver(unspecified)

	leader := goSolve(context.Background(), r, "x")
	<-inner.started
	follower := joinFollower(t, context.Background(), r)
	close(release)

	require.ErrorIs(t, receive(t, leader).err, errBoom)
	require.ErrorIs(t, receive(t, follower).err, errBoom)
	require.EqualValues(t, 1, inner.calls.Load())
}

func TestSingleflightSolverRecoversPanics(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(func(context.Context, int32) ([]adapter.TupleRow, error) {
		<-release
		panic("adapter bug")
	})
	r := newSFReader(t, inner).Solver(unspecified)

	leader := goSolve(context.Background(), r, "x")
	<-inner.started
	follower := joinFollower(t, context.Background(), r)
	close(release)

	leaderErr := receive(t, leader).err
	require.ErrorContains(t, leaderErr, "adapter bug")
	require.ErrorContains(t, leaderErr, "TestSingleflightSolverRecoversPanics", "the panic's stack is kept")
	require.ErrorContains(t, receive(t, follower).err, "adapter bug")
}

func TestSingleflightSolverCancelledCallerDoesNotSolve(t *testing.T) {
	inner := newSFInner(func(context.Context, int32) ([]adapter.TupleRow, error) { return nil, nil })
	r := newSFReader(t, inner).Solver(unspecified)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, solve(ctx, r, "x").err, context.Canceled)
	require.Zero(t, inner.calls.Load())
}

func TestSingleflightSolverNilInner(t *testing.T) {
	require.Nil(t, newSFReader(t, nil).Solver(unspecified))
}
