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
	"golang.org/x/sync/singleflight"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/internal/mocks"
	"github.com/openfga/openfga/internal/utils/apimethod"
	"github.com/openfga/openfga/pkg/server/config"
	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/adapter/ast"
)

// sfInner is a Resolver whose Resolve calls run, after recording the call.
type sfInner struct {
	calls   atomic.Int32
	started chan context.Context // receives each call's ctx
	run     func(ctx context.Context, call int32) ([]adapter.TupleRow, error)
}

func newSFInner(run func(ctx context.Context, call int32) ([]adapter.TupleRow, error)) *sfInner {
	return &sfInner{started: make(chan context.Context, 16), run: run}
}

func (r *sfInner) Resolve(ctx context.Context, _ string, _ ast.Subproblem, _ string, _ ...string) (bool, []adapter.TupleRow, error) {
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

// waitingCtx closes waiting the first time Done is called. Resolve first calls Done when it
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

func newSFReader(t *testing.T, inner adapter.Resolver, requestTimeout time.Duration) *SingleflightTupleReader {
	t.Helper()
	ds := mocks.NewMockRelationshipTupleReader(gomock.NewController(t))
	ds.EXPECT().Resolver(gomock.Any()).Return(inner).AnyTimes()
	return NewSingleflightTupleReader(ds, &singleflight.Group{}, requestTimeout)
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
	at   time.Time // when Resolve returned
}

func resolve(ctx context.Context, r adapter.Resolver, objectID string) callResult {
	_, rows, err := r.Resolve(ctx, "store", sfSub, "anne", objectID)
	res := callResult{rows: rows, err: err, at: time.Now()}
	for _, row := range rows {
		res.ids = append(res.ids, row.ObjectID)
	}
	return res
}

func goResolve(ctx context.Context, r adapter.Resolver, objectID string) <-chan callResult {
	ch := make(chan callResult, 1)
	go func() { ch <- resolve(ctx, r, objectID) }()
	return ch
}

// joinFollower starts a caller for "x" and returns once it waits on the in-flight call.
func joinFollower(ctx context.Context, r adapter.Resolver) <-chan callResult {
	w := newWaitingCtx(ctx)
	ch := goResolve(w, r, "x")
	<-w.waiting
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

func TestSingleflightResolverSharesConcurrentCalls(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(blockUntil(release, "doc:1", "doc:2"))
	r := newSFReader(t, inner, time.Second).Resolver(unspecified)

	results := []<-chan callResult{goResolve(context.Background(), r, "x")}
	<-inner.started
	for range 9 {
		results = append(results, joinFollower(context.Background(), r))
	}
	close(release)

	for _, ch := range results {
		res := receive(t, ch)
		require.NoError(t, res.err)
		require.Equal(t, []string{"doc:1", "doc:2"}, res.ids, "each caller gets every row")
	}
	require.EqualValues(t, 1, inner.calls.Load())
}

// Callers share the backing array, so an append by one must not write into it.
func TestSingleflightResolverSharedRowsAreClipped(t *testing.T) {
	inner := newSFInner(func(context.Context, int32) ([]adapter.TupleRow, error) {
		return append(make([]adapter.TupleRow, 0, 8), tupleRows("doc:1")...), nil
	})
	r := newSFReader(t, inner, time.Second).Resolver(unspecified)

	res := resolve(context.Background(), r, "x")
	require.NoError(t, res.err)
	require.Equal(t, len(res.rows), cap(res.rows))
}

func TestSingleflightResolverDistinctCallsRunSeparately(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(blockUntil(release, "doc:1"))
	r := newSFReader(t, inner, time.Second).Resolver(unspecified)

	a := goResolve(context.Background(), r, "a")
	b := goResolve(context.Background(), r, "b")
	<-inner.started
	<-inner.started
	close(release)

	require.NoError(t, receive(t, a).err)
	require.NoError(t, receive(t, b).err)
	require.EqualValues(t, 2, inner.calls.Load())
}

func TestSingleflightResolverSequentialCallsRunAgain(t *testing.T) {
	inner := newSFInner(func(context.Context, int32) ([]adapter.TupleRow, error) {
		return tupleRows("doc:1"), nil
	})
	r := newSFReader(t, inner, time.Second).Resolver(unspecified)

	require.NoError(t, resolve(context.Background(), r, "x").err)
	require.NoError(t, resolve(context.Background(), r, "x").err)
	require.EqualValues(t, 2, inner.calls.Load(), "nothing is shared once a call completes")
}

func TestSingleflightResolverCancelledFollowerReturnsEarly(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(blockUntil(release, "doc:1"))
	r := newSFReader(t, inner, time.Second).Resolver(unspecified)

	leader := goResolve(context.Background(), r, "x")
	<-inner.started
	ctx, cancel := context.WithCancel(context.Background())
	follower := joinFollower(ctx, r)
	other := joinFollower(context.Background(), r)

	cancel()
	require.ErrorIs(t, receive(t, follower).err, context.Canceled)

	close(release)
	require.Equal(t, []string{"doc:1"}, receive(t, leader).ids)
	require.Equal(t, []string{"doc:1"}, receive(t, other).ids)
	require.EqualValues(t, 1, inner.calls.Load())
}

// Below a layer that ignores cancellation (ContextTracerWrapper when propagation is off), the
// call finishes and followers share it.
func TestSingleflightResolverCancelledLeaderShieldedBelow(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(func(context.Context, int32) ([]adapter.TupleRow, error) {
		<-release
		return tupleRows("doc:1"), nil
	})
	r := newSFReader(t, inner, time.Second).Resolver(unspecified)

	ctx, cancel := context.WithCancel(context.Background())
	leader := goResolve(ctx, r, "x")
	innerCtx := <-inner.started
	follower := joinFollower(context.Background(), r)

	cancel()
	require.ErrorIs(t, receive(t, leader).err, context.Canceled)
	require.Eventually(t, func() bool { return innerCtx.Err() != nil }, time.Second, time.Millisecond,
		"the leader's cancellation is forwarded")

	close(release)
	res := receive(t, follower)
	require.NoError(t, res.err)
	require.Equal(t, []string{"doc:1"}, res.ids)
	require.EqualValues(t, 1, inner.calls.Load())
}

// When the cancellation reaches the datastore (propagation on), followers retry without it.
func TestSingleflightResolverCancelledLeaderHonoredBelow(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(blockUntil(release, "doc:1"))
	r := newSFReader(t, inner, time.Second).Resolver(unspecified)

	ctx, cancel := context.WithCancel(context.Background())
	leader := goResolve(ctx, r, "x")
	<-inner.started
	follower := joinFollower(context.Background(), r)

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
func TestSingleflightResolverLeaderCancelledInBoundedWait(t *testing.T) {
	releaseHolder := make(chan struct{})
	inner := newSFInner(func(_ context.Context, call int32) ([]adapter.TupleRow, error) {
		if call == 1 {
			<-releaseHolder
		}
		return tupleRows("doc:1"), nil
	})
	ds := mocks.NewMockOpenFGADatastore(gomock.NewController(t))
	ds.EXPECT().Resolver(gomock.Any()).Return(inner).AnyTimes()
	bounded := NewBoundedTupleReader(ds, &Operation{Method: apimethod.Check, Concurrency: 1})
	r := NewSingleflightTupleReader(bounded, &singleflight.Group{}, time.Second).Resolver(unspecified)

	holder := goResolve(context.Background(), bounded.Resolver(unspecified), "other")
	<-inner.started // holder has the only slot

	ctx, cancel := context.WithCancel(context.Background())
	leader := goResolve(ctx, r, "x") // waits for the slot inside its flight
	follower := joinFollower(context.Background(), r)

	cancel()
	require.ErrorIs(t, receive(t, leader).err, context.Canceled)

	close(releaseHolder)
	require.NoError(t, receive(t, holder).err)
	res := receive(t, follower)
	require.NoError(t, res.err)
	require.Equal(t, []string{"doc:1"}, res.ids)
}

func TestSingleflightResolverDeadline(t *testing.T) {
	cases := []struct {
		name           string
		requestTimeout time.Duration
		callerTimeout  time.Duration // 0: no deadline
		want           time.Duration // 0: no deadline
	}{
		{"caller has more time than half the request timeout", 4 * time.Second, 10 * time.Second, 10 * time.Second},
		{"caller has less time than half the request timeout", 4 * time.Second, 100 * time.Millisecond, 2 * time.Second},
		{"caller without a deadline", 4 * time.Second, 0, 0},
		{"non-positive request timeout uses the default", 0, 100 * time.Millisecond, config.DefaultRequestTimeout / 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inner := newSFInner(func(context.Context, int32) ([]adapter.TupleRow, error) {
				return nil, nil
			})
			r := newSFReader(t, inner, tc.requestTimeout).Resolver(unspecified)

			ctx := context.Background()
			if tc.callerTimeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.callerTimeout)
				defer cancel()
			}
			start := time.Now()
			require.NoError(t, resolve(ctx, r, "x").err)

			deadline, ok := (<-inner.started).Deadline()
			if tc.want == 0 {
				require.False(t, ok, "a caller without a deadline gets a call without one")
				return
			}
			require.True(t, ok)
			require.WithinDuration(t, start.Add(tc.want), deadline, 250*time.Millisecond)
		})
	}
}

func TestSingleflightResolverRetriesAfterSharedTimeout(t *testing.T) {
	const requestTimeout = 200 * time.Millisecond
	inner := newSFInner(func(ctx context.Context, call int32) ([]adapter.TupleRow, error) {
		if call == 1 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return tupleRows("doc:1"), nil
	})
	r := newSFReader(t, inner, requestTimeout).Resolver(unspecified)

	leaderCtx, cancelLeader := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelLeader()
	start := time.Now()
	leader := goResolve(leaderCtx, r, "x")
	firstCtx := <-inner.started

	followerCtx, cancelFollower := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelFollower()
	follower := joinFollower(followerCtx, r)

	require.ErrorIs(t, receive(t, leader).err, context.DeadlineExceeded)
	firstDeadline, _ := firstCtx.Deadline()
	require.WithinDuration(t, start.Add(requestTimeout/2), firstDeadline, 50*time.Millisecond,
		"an almost expired leader still gives followers half the request timeout")

	res := receive(t, follower)
	require.NoError(t, res.err)
	require.Equal(t, []string{"doc:1"}, res.ids)

	secondDeadline, _ := (<-inner.started).Deadline()
	followerDeadline, _ := followerCtx.Deadline()
	require.WithinDuration(t, followerDeadline, secondDeadline, 50*time.Millisecond,
		"the retrying caller's own deadline bounds its flight")

	require.EqualValues(t, 2, inner.calls.Load())
}

func TestSingleflightResolverTimesOutOnlyAtCallersDeadline(t *testing.T) {
	inner := newSFInner(func(ctx context.Context, _ int32) ([]adapter.TupleRow, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	r := newSFReader(t, inner, 200*time.Millisecond).Resolver(unspecified)

	leaderCtx, cancelLeader := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelLeader()
	leader := goResolve(leaderCtx, r, "x")
	<-inner.started

	followerCtx, cancelFollower := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancelFollower()
	follower := joinFollower(followerCtx, r)

	require.ErrorIs(t, receive(t, leader).err, context.DeadlineExceeded)
	res := receive(t, follower)
	require.ErrorIs(t, res.err, context.DeadlineExceeded)
	deadline, _ := followerCtx.Deadline()
	require.False(t, res.at.Before(deadline), "returned a timeout %s before its own deadline", deadline.Sub(res.at))

	// Every flight lasts at least half the request timeout, which bounds the attempts.
	require.GreaterOrEqual(t, inner.calls.Load(), int32(2))
	require.LessOrEqual(t, inner.calls.Load(), int32(4))
}

// Followers of a timed-out flight retry together, and whichever is first leads the next flight
// with its own, possibly shorter, deadline. A caller with time left must keep retrying past it.
func TestSingleflightResolverRetriesPastShorterRetriedFlights(t *testing.T) {
	const requestTimeout = 400 * time.Millisecond // every flight lasts at least 200ms
	inner := newSFInner(func(ctx context.Context, _ int32) ([]adapter.TupleRow, error) {
		select {
		case <-time.After(300 * time.Millisecond):
			return tupleRows("doc:1"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	r := newSFReader(t, inner, requestTimeout).Resolver(unspecified)

	leaderCtx, cancelLeader := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelLeader()
	leader := goResolve(leaderCtx, r, "x")
	<-inner.started

	longCtx, cancelLong := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelLong()
	long := joinFollower(longCtx, r)
	var short []<-chan callResult
	for range 4 {
		ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		defer cancel()
		short = append(short, joinFollower(ctx, r))
	}

	require.ErrorIs(t, receive(t, leader).err, context.DeadlineExceeded)
	for _, ch := range short {
		require.ErrorIs(t, receive(t, ch).err, context.DeadlineExceeded)
	}
	res := receive(t, long)
	require.NoError(t, res.err)
	require.Equal(t, []string{"doc:1"}, res.ids)
}

func TestSingleflightResolverSharesErrorsWithoutRetry(t *testing.T) {
	errBoom := errors.New("boom")
	release := make(chan struct{})
	inner := newSFInner(func(context.Context, int32) ([]adapter.TupleRow, error) {
		<-release
		return nil, errBoom
	})
	r := newSFReader(t, inner, time.Second).Resolver(unspecified)

	leader := goResolve(context.Background(), r, "x")
	<-inner.started
	follower := joinFollower(context.Background(), r)
	close(release)

	require.ErrorIs(t, receive(t, leader).err, errBoom)
	require.ErrorIs(t, receive(t, follower).err, errBoom)
	require.EqualValues(t, 1, inner.calls.Load())
}

func TestSingleflightResolverRecoversPanics(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(func(context.Context, int32) ([]adapter.TupleRow, error) {
		<-release
		panic("adapter bug")
	})
	r := newSFReader(t, inner, time.Second).Resolver(unspecified)

	leader := goResolve(context.Background(), r, "x")
	<-inner.started
	follower := joinFollower(context.Background(), r)
	close(release)

	require.ErrorContains(t, receive(t, leader).err, "adapter bug")
	require.ErrorContains(t, receive(t, follower).err, "adapter bug")
}

func TestSingleflightResolverCancelledCallerDoesNotResolve(t *testing.T) {
	inner := newSFInner(func(context.Context, int32) ([]adapter.TupleRow, error) { return nil, nil })
	r := newSFReader(t, inner, time.Second).Resolver(unspecified)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, resolve(ctx, r, "x").err, context.Canceled)
	require.Zero(t, inner.calls.Load())
}

func TestSingleflightResolverReleasesBoundedSlot(t *testing.T) {
	ds := mocks.NewMockOpenFGADatastore(gomock.NewController(t))
	ds.EXPECT().Resolver(gomock.Any()).Return(newSFInner(func(context.Context, int32) ([]adapter.TupleRow, error) {
		return tupleRows("doc:1"), nil
	})).AnyTimes()
	bounded := NewBoundedTupleReader(ds, &Operation{Method: apimethod.Check, Concurrency: 1})
	r := NewSingleflightTupleReader(bounded, &singleflight.Group{}, time.Second).Resolver(unspecified)

	require.NoError(t, resolve(context.Background(), r, "a").err)

	// With one slot, this only succeeds if the first call released its slot.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.Equal(t, []string{"doc:1"}, resolve(ctx, r, "b").ids)
	require.EqualValues(t, 2, bounded.GetMetadata().DatastoreQueryCount)
}

func TestSingleflightResolverNilInner(t *testing.T) {
	require.Nil(t, newSFReader(t, nil, time.Second).Resolver(unspecified))
}

func TestSingleflightResolverHigherConsistencyUsesInner(t *testing.T) {
	inner := newSFInner(nil)
	got := newSFReader(t, inner, time.Second).Resolver(openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY)
	require.Same(t, inner, got)
}

// Without a deadline, a call slower than the request timeout must still complete rather than
// time out and be retried by the same caller forever.
func TestSingleflightResolverCallerWithoutDeadlineCompletes(t *testing.T) {
	const requestTimeout = 200 * time.Millisecond
	slow := func(ctx context.Context, _ int32) ([]adapter.TupleRow, error) {
		select {
		case <-time.After(3 * requestTimeout):
			return tupleRows("doc:1"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	t.Run("alone", func(t *testing.T) {
		inner := newSFInner(slow)
		r := newSFReader(t, inner, requestTimeout).Resolver(unspecified)

		res := receive(t, goResolve(context.Background(), r, "x"))
		require.NoError(t, res.err)
		require.Equal(t, []string{"doc:1"}, res.ids)
		require.EqualValues(t, 1, inner.calls.Load())
	})

	t.Run("after joining a flight that timed out", func(t *testing.T) {
		inner := newSFInner(slow)
		r := newSFReader(t, inner, requestTimeout).Resolver(unspecified)

		leaderCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		leader := goResolve(leaderCtx, r, "x")
		<-inner.started
		follower := joinFollower(context.Background(), r)

		require.ErrorIs(t, receive(t, leader).err, context.DeadlineExceeded)
		res := receive(t, follower)
		require.NoError(t, res.err)
		require.Equal(t, []string{"doc:1"}, res.ids)
		require.EqualValues(t, 2, inner.calls.Load(), "the follower leads one retry, which has no deadline")
	})
}

// The shared call recovers a panic, so the request keeps using its bounded reader afterwards.
func TestSingleflightResolverPanicReleasesBoundedSlot(t *testing.T) {
	inner := newSFInner(func(_ context.Context, call int32) ([]adapter.TupleRow, error) {
		if call == 1 {
			panic("adapter bug")
		}
		return tupleRows("doc:1"), nil
	})
	ds := mocks.NewMockOpenFGADatastore(gomock.NewController(t))
	ds.EXPECT().Resolver(gomock.Any()).Return(inner).AnyTimes()
	bounded := NewBoundedTupleReader(ds, &Operation{Method: apimethod.Check, Concurrency: 1})
	r := NewSingleflightTupleReader(bounded, &singleflight.Group{}, time.Second).Resolver(unspecified)

	require.ErrorContains(t, resolve(context.Background(), r, "a").err, "adapter bug")

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	res := resolve(ctx, r, "b")
	require.NoError(t, res.err, "the panicking call's slot was released")
	require.Equal(t, []string{"doc:1"}, res.ids)
}
