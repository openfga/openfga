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
	"github.com/openfga/openfga/pkg/storage/adapter/query"
)

// driverRows is a driver-like Rows that scans into *any.
type driverRows struct {
	data [][]any
	pos  int
}

func (r *driverRows) Next() bool {
	if r.pos >= len(r.data) {
		return false
	}
	r.pos++
	return true
}

func (r *driverRows) Scan(dest ...any) error {
	for i, d := range dest {
		*d.(*any) = r.data[r.pos-1][i]
	}
	return nil
}

func (r *driverRows) Close() error { return nil }
func (r *driverRows) Err() error   { return nil }

// sfInner is a Querier whose Execute calls run, after recording the call.
type sfInner struct {
	calls   atomic.Int32
	started chan context.Context // receives each call's ctx
	run     func(ctx context.Context, call int32) (adapter.Rows, error)
}

func newSFInner(run func(ctx context.Context, call int32) (adapter.Rows, error)) *sfInner {
	return &sfInner{started: make(chan context.Context, 16), run: run}
}

func (q *sfInner) Execute(ctx context.Context, _ *query.Statement) (adapter.Rows, error) {
	n := q.calls.Add(1)
	q.started <- ctx
	return q.run(ctx, n)
}

// blockUntil returns rows of data once release is closed, or the ctx error if ctx ends first.
func blockUntil(release <-chan struct{}, data [][]any) func(context.Context, int32) (adapter.Rows, error) {
	return func(ctx context.Context, _ int32) (adapter.Rows, error) {
		select {
		case <-release:
			return &driverRows{data: data}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// waitingCtx closes waiting the first time Done is called. Execute first calls Done when it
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

func newSFReader(t *testing.T, inner adapter.Querier, requestTimeout time.Duration) *SingleflightTupleReader {
	t.Helper()
	ds := mocks.NewMockRelationshipTupleReader(gomock.NewController(t))
	ds.EXPECT().Querier(gomock.Any()).Return(inner).AnyTimes()
	return NewSingleflightTupleReader(ds, &singleflight.Group{}, requestTimeout)
}

func sfStmt(objectID string) *query.Statement {
	a := query.NewTuple("a")
	return query.Select(a.ObjectID()).From(a).Where(query.Eq(a.ObjectID(), query.Bind(objectID)))
}

type sfResult struct {
	ids []string
	err error
	at  time.Time // when Execute returned
}

func execStrings(ctx context.Context, q adapter.Querier, stmt *query.Statement) sfResult {
	rows, err := q.Execute(ctx, stmt)
	at := time.Now()
	if err != nil {
		return sfResult{err: err, at: at}
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return sfResult{err: err, at: at}
		}
		ids = append(ids, s)
	}
	return sfResult{ids: ids, err: rows.Err(), at: at}
}

func goExec(ctx context.Context, q adapter.Querier, stmt *query.Statement) <-chan sfResult {
	ch := make(chan sfResult, 1)
	go func() { ch <- execStrings(ctx, q, stmt) }()
	return ch
}

// joinFollower starts a caller and returns once it waits on the in-flight statement.
func joinFollower(ctx context.Context, q adapter.Querier, stmt *query.Statement) <-chan sfResult {
	w := newWaitingCtx(ctx)
	ch := goExec(w, q, stmt)
	<-w.waiting
	return ch
}

func receive(t *testing.T, ch <-chan sfResult) sfResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("caller did not return")
		return sfResult{}
	}
}

var unspecified = openfgav1.ConsistencyPreference_UNSPECIFIED

func TestSingleflightQuerierSharesConcurrentStatements(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(blockUntil(release, [][]any{{"doc:1"}, {"doc:2"}}))
	q := newSFReader(t, inner, time.Second).Querier(unspecified)
	stmt := sfStmt("x")

	results := []<-chan sfResult{goExec(context.Background(), q, stmt)}
	<-inner.started
	for range 9 {
		results = append(results, joinFollower(context.Background(), q, stmt))
	}
	close(release)

	for _, ch := range results {
		r := receive(t, ch)
		require.NoError(t, r.err)
		require.Equal(t, []string{"doc:1", "doc:2"}, r.ids, "each caller reads every row from its own cursor")
	}
	require.EqualValues(t, 1, inner.calls.Load())
}

func TestSingleflightQuerierDistinctStatementsRunSeparately(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(blockUntil(release, [][]any{{"doc:1"}}))
	q := newSFReader(t, inner, time.Second).Querier(unspecified)

	a := goExec(context.Background(), q, sfStmt("a"))
	b := goExec(context.Background(), q, sfStmt("b"))
	<-inner.started
	<-inner.started
	close(release)

	require.NoError(t, receive(t, a).err)
	require.NoError(t, receive(t, b).err)
	require.EqualValues(t, 2, inner.calls.Load())
}

func TestSingleflightQuerierSequentialStatementsRunAgain(t *testing.T) {
	inner := newSFInner(func(context.Context, int32) (adapter.Rows, error) {
		return &driverRows{data: [][]any{{"doc:1"}}}, nil
	})
	q := newSFReader(t, inner, time.Second).Querier(unspecified)

	require.NoError(t, execStrings(context.Background(), q, sfStmt("x")).err)
	require.NoError(t, execStrings(context.Background(), q, sfStmt("x")).err)
	require.EqualValues(t, 2, inner.calls.Load(), "nothing is shared once a statement completes")
}

func TestSingleflightQuerierCancelledFollowerReturnsEarly(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(blockUntil(release, [][]any{{"doc:1"}}))
	q := newSFReader(t, inner, time.Second).Querier(unspecified)
	stmt := sfStmt("x")

	leader := goExec(context.Background(), q, stmt)
	<-inner.started
	ctx, cancel := context.WithCancel(context.Background())
	follower := joinFollower(ctx, q, stmt)
	other := joinFollower(context.Background(), q, stmt)

	cancel()
	require.ErrorIs(t, receive(t, follower).err, context.Canceled)

	close(release)
	require.Equal(t, []string{"doc:1"}, receive(t, leader).ids)
	require.Equal(t, []string{"doc:1"}, receive(t, other).ids)
	require.EqualValues(t, 1, inner.calls.Load())
}

// Below a layer that ignores cancellation (ContextTracerWrapper when propagation is off), the
// statement finishes and followers share it.
func TestSingleflightQuerierCancelledLeaderShieldedBelow(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(func(context.Context, int32) (adapter.Rows, error) {
		<-release
		return &driverRows{data: [][]any{{"doc:1"}}}, nil
	})
	q := newSFReader(t, inner, time.Second).Querier(unspecified)
	stmt := sfStmt("x")

	ctx, cancel := context.WithCancel(context.Background())
	leader := goExec(ctx, q, stmt)
	innerCtx := <-inner.started
	follower := joinFollower(context.Background(), q, stmt)

	cancel()
	require.ErrorIs(t, receive(t, leader).err, context.Canceled)
	require.Eventually(t, func() bool { return innerCtx.Err() != nil }, time.Second, time.Millisecond,
		"the leader's cancellation is forwarded")

	close(release)
	r := receive(t, follower)
	require.NoError(t, r.err)
	require.Equal(t, []string{"doc:1"}, r.ids)
	require.EqualValues(t, 1, inner.calls.Load())
}

// When the cancellation reaches the datastore (propagation on), followers retry without it.
func TestSingleflightQuerierCancelledLeaderHonoredBelow(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(blockUntil(release, [][]any{{"doc:1"}}))
	q := newSFReader(t, inner, time.Second).Querier(unspecified)
	stmt := sfStmt("x")

	ctx, cancel := context.WithCancel(context.Background())
	leader := goExec(ctx, q, stmt)
	<-inner.started
	follower := joinFollower(context.Background(), q, stmt)

	cancel()
	require.ErrorIs(t, receive(t, leader).err, context.Canceled)
	select {
	case retryCtx := <-inner.started: // the follower leads a new flight
		require.NoError(t, retryCtx.Err())
	case <-time.After(5 * time.Second):
		t.Fatal("the follower did not retry")
	}

	close(release)
	r := receive(t, follower)
	require.NoError(t, r.err)
	require.Equal(t, []string{"doc:1"}, r.ids)
	require.EqualValues(t, 2, inner.calls.Load())
}

// A leader cancelled while waiting for a concurrency slot must not fail its followers.
func TestSingleflightQuerierLeaderCancelledInBoundedWait(t *testing.T) {
	releaseHolder := make(chan struct{})
	inner := newSFInner(func(ctx context.Context, call int32) (adapter.Rows, error) {
		if call == 1 {
			<-releaseHolder
		}
		return &driverRows{data: [][]any{{"doc:1"}}}, nil
	})
	ds := mocks.NewMockOpenFGADatastore(gomock.NewController(t))
	ds.EXPECT().Querier(gomock.Any()).Return(inner).AnyTimes()
	bounded := NewBoundedTupleReader(ds, &Operation{Method: apimethod.Check, Concurrency: 1})
	q := NewSingleflightTupleReader(bounded, &singleflight.Group{}, time.Second).Querier(unspecified)

	holder := make(chan error, 1)
	go func() {
		rows, err := bounded.Querier(unspecified).Execute(context.Background(), sfStmt("other"))
		if err == nil {
			err = rows.Close() // releases the slot
		}
		holder <- err
	}()
	<-inner.started // holder has the only slot

	ctx, cancel := context.WithCancel(context.Background())
	stmt := sfStmt("x")
	leader := goExec(ctx, q, stmt) // waits for the slot inside its flight
	follower := joinFollower(context.Background(), q, stmt)

	cancel()
	require.ErrorIs(t, receive(t, leader).err, context.Canceled)

	close(releaseHolder)
	require.NoError(t, <-holder)
	r := receive(t, follower)
	require.NoError(t, r.err)
	require.Equal(t, []string{"doc:1"}, r.ids)
}

func TestSingleflightQuerierDeadline(t *testing.T) {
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
			inner := newSFInner(func(context.Context, int32) (adapter.Rows, error) {
				return &driverRows{}, nil
			})
			q := newSFReader(t, inner, tc.requestTimeout).Querier(unspecified)

			ctx := context.Background()
			if tc.callerTimeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.callerTimeout)
				defer cancel()
			}
			start := time.Now()
			require.NoError(t, execStrings(ctx, q, sfStmt("x")).err)

			deadline, ok := (<-inner.started).Deadline()
			if tc.want == 0 {
				require.False(t, ok, "a caller without a deadline gets a statement without one")
				return
			}
			require.True(t, ok)
			require.WithinDuration(t, start.Add(tc.want), deadline, 250*time.Millisecond)
		})
	}
}

func TestSingleflightQuerierRetriesAfterSharedTimeout(t *testing.T) {
	const requestTimeout = 200 * time.Millisecond
	inner := newSFInner(func(ctx context.Context, call int32) (adapter.Rows, error) {
		if call == 1 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return &driverRows{data: [][]any{{"doc:1"}}}, nil
	})
	q := newSFReader(t, inner, requestTimeout).Querier(unspecified)
	stmt := sfStmt("x")

	leaderCtx, cancelLeader := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelLeader()
	start := time.Now()
	leader := goExec(leaderCtx, q, stmt)
	firstCtx := <-inner.started

	followerCtx, cancelFollower := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelFollower()
	follower := joinFollower(followerCtx, q, stmt)

	require.ErrorIs(t, receive(t, leader).err, context.DeadlineExceeded)
	firstDeadline, _ := firstCtx.Deadline()
	require.WithinDuration(t, start.Add(requestTimeout/2), firstDeadline, 50*time.Millisecond,
		"an almost expired leader still gives followers half the request timeout")

	r := receive(t, follower)
	require.NoError(t, r.err)
	require.Equal(t, []string{"doc:1"}, r.ids)

	secondDeadline, _ := (<-inner.started).Deadline()
	followerDeadline, _ := followerCtx.Deadline()
	require.WithinDuration(t, followerDeadline, secondDeadline, 50*time.Millisecond,
		"the retrying caller's own deadline bounds its flight")

	require.EqualValues(t, 2, inner.calls.Load())
}

func TestSingleflightQuerierTimesOutOnlyAtCallersDeadline(t *testing.T) {
	inner := newSFInner(func(ctx context.Context, _ int32) (adapter.Rows, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	q := newSFReader(t, inner, 200*time.Millisecond).Querier(unspecified)
	stmt := sfStmt("x")

	leaderCtx, cancelLeader := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelLeader()
	leader := goExec(leaderCtx, q, stmt)
	<-inner.started

	followerCtx, cancelFollower := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancelFollower()
	follower := joinFollower(followerCtx, q, stmt)

	require.ErrorIs(t, receive(t, leader).err, context.DeadlineExceeded)
	r := receive(t, follower)
	require.ErrorIs(t, r.err, context.DeadlineExceeded)
	deadline, _ := followerCtx.Deadline()
	require.False(t, r.at.Before(deadline), "returned a timeout %s before its own deadline", deadline.Sub(r.at))

	// Every flight lasts at least half the request timeout, which bounds the attempts.
	require.GreaterOrEqual(t, inner.calls.Load(), int32(2))
	require.LessOrEqual(t, inner.calls.Load(), int32(4))
}

// Followers of a timed-out flight retry together, and whichever is first leads the next flight
// with its own, possibly shorter, deadline. A caller with time left must keep retrying past it.
func TestSingleflightQuerierRetriesPastShorterRetriedFlights(t *testing.T) {
	const requestTimeout = 400 * time.Millisecond // every flight lasts at least 200ms
	inner := newSFInner(func(ctx context.Context, _ int32) (adapter.Rows, error) {
		select {
		case <-time.After(300 * time.Millisecond):
			return &driverRows{data: [][]any{{"doc:1"}}}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	q := newSFReader(t, inner, requestTimeout).Querier(unspecified)
	stmt := sfStmt("x")

	leaderCtx, cancelLeader := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelLeader()
	leader := goExec(leaderCtx, q, stmt)
	<-inner.started

	longCtx, cancelLong := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelLong()
	long := joinFollower(longCtx, q, stmt)
	var short []<-chan sfResult
	for range 4 {
		ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		defer cancel()
		short = append(short, joinFollower(ctx, q, stmt))
	}

	require.ErrorIs(t, receive(t, leader).err, context.DeadlineExceeded)
	for _, ch := range short {
		require.ErrorIs(t, receive(t, ch).err, context.DeadlineExceeded)
	}
	r := receive(t, long)
	require.NoError(t, r.err)
	require.Equal(t, []string{"doc:1"}, r.ids)
}

func TestSingleflightQuerierSharesErrorsWithoutRetry(t *testing.T) {
	errBoom := errors.New("boom")
	release := make(chan struct{})
	inner := newSFInner(func(context.Context, int32) (adapter.Rows, error) {
		<-release
		return nil, errBoom
	})
	q := newSFReader(t, inner, time.Second).Querier(unspecified)
	stmt := sfStmt("x")

	leader := goExec(context.Background(), q, stmt)
	<-inner.started
	follower := joinFollower(context.Background(), q, stmt)
	close(release)

	require.ErrorIs(t, receive(t, leader).err, errBoom)
	require.ErrorIs(t, receive(t, follower).err, errBoom)
	require.EqualValues(t, 1, inner.calls.Load())
}

func TestSingleflightQuerierRecoversPanics(t *testing.T) {
	release := make(chan struct{})
	inner := newSFInner(func(context.Context, int32) (adapter.Rows, error) {
		<-release
		panic("renderer bug")
	})
	q := newSFReader(t, inner, time.Second).Querier(unspecified)
	stmt := sfStmt("x")

	leader := goExec(context.Background(), q, stmt)
	<-inner.started
	follower := joinFollower(context.Background(), q, stmt)
	close(release)

	require.ErrorContains(t, receive(t, leader).err, "renderer bug")
	require.ErrorContains(t, receive(t, follower).err, "renderer bug")
}

func TestSingleflightQuerierBypass(t *testing.T) {
	cases := []struct {
		name        string
		consistency openfgav1.ConsistencyPreference
		stmt        *query.Statement
	}{
		{"higher consistency", openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY, sfStmt("x")},
		{"no columns", unspecified, &query.Statement{}},
		{"unkeyable statement", unspecified, &query.Statement{Select: ast.Select{
			Columns: []ast.Projection{ast.ColNode{Alias: "a", Name: ast.ColObjectID}},
			Where:   ast.CompareNode{Left: ast.BindNode{Value: struct{}{}}},
		}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := &driverRows{}
			inner := newSFInner(func(context.Context, int32) (adapter.Rows, error) { return rows, nil })
			q := newSFReader(t, inner, time.Second).Querier(tc.consistency)

			for range 2 {
				got, err := q.Execute(context.Background(), tc.stmt)
				require.NoError(t, err)
				require.Same(t, rows, got, "bypassed statements return the inner Rows unbuffered")
			}
			require.EqualValues(t, 2, inner.calls.Load())
		})
	}
}

func TestSingleflightQuerierCancelledCallerDoesNotExecute(t *testing.T) {
	inner := newSFInner(func(context.Context, int32) (adapter.Rows, error) { return &driverRows{}, nil })
	q := newSFReader(t, inner, time.Second).Querier(unspecified)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := q.Execute(ctx, sfStmt("x"))
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, inner.calls.Load())
}

// Buffering a StaticRows would scan into *any, which StaticRows rejects, so this only passes if the
// inner StaticRows is copied rather than buffered.
func TestSingleflightQuerierCopiesStaticRows(t *testing.T) {
	inner := newSFInner(func(context.Context, int32) (adapter.Rows, error) {
		return adapter.NewStaticRows([][]any{{"doc:1"}, {"doc:2"}}), nil
	})
	q := newSFReader(t, inner, time.Second).Querier(unspecified)

	r := execStrings(context.Background(), q, sfStmt("x"))
	require.NoError(t, r.err)
	require.Equal(t, []string{"doc:1", "doc:2"}, r.ids)
}

func TestSingleflightQuerierReleasesBoundedSlot(t *testing.T) {
	ds := mocks.NewMockOpenFGADatastore(gomock.NewController(t))
	ds.EXPECT().Querier(gomock.Any()).Return(newSFInner(func(context.Context, int32) (adapter.Rows, error) {
		return &driverRows{data: [][]any{{"doc:1"}}}, nil
	})).AnyTimes()
	bounded := NewBoundedTupleReader(ds, &Operation{Method: apimethod.Check, Concurrency: 1})
	q := NewSingleflightTupleReader(bounded, &singleflight.Group{}, time.Second).Querier(unspecified)

	held, err := q.Execute(context.Background(), sfStmt("a"))
	require.NoError(t, err)
	defer held.Close()

	// With one slot, this only succeeds if buffering released the first statement's slot.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.Equal(t, []string{"doc:1"}, execStrings(ctx, q, sfStmt("b")).ids)
	require.EqualValues(t, 2, bounded.GetMetadata().DatastoreQueryCount)
}

func TestSingleflightQuerierNilInner(t *testing.T) {
	require.Nil(t, newSFReader(t, nil, time.Second).Querier(unspecified))
}

func TestSingleflightQuerierHigherConsistencyUsesInner(t *testing.T) {
	inner := newSFInner(nil)
	got := newSFReader(t, inner, time.Second).Querier(openfgav1.ConsistencyPreference_HIGHER_CONSISTENCY)
	require.Same(t, inner, got)
}

// Without a deadline, a statement slower than the request timeout must still complete rather than
// time out and be retried by the same caller forever.
func TestSingleflightQuerierCallerWithoutDeadlineCompletes(t *testing.T) {
	const requestTimeout = 200 * time.Millisecond
	slow := func(ctx context.Context, _ int32) (adapter.Rows, error) {
		select {
		case <-time.After(3 * requestTimeout):
			return &driverRows{data: [][]any{{"doc:1"}}}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	t.Run("alone", func(t *testing.T) {
		inner := newSFInner(slow)
		q := newSFReader(t, inner, requestTimeout).Querier(unspecified)

		r := receive(t, goExec(context.Background(), q, sfStmt("x")))
		require.NoError(t, r.err)
		require.Equal(t, []string{"doc:1"}, r.ids)
		require.EqualValues(t, 1, inner.calls.Load())
	})

	t.Run("after joining a flight that timed out", func(t *testing.T) {
		inner := newSFInner(slow)
		q := newSFReader(t, inner, requestTimeout).Querier(unspecified)
		stmt := sfStmt("x")

		leaderCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		leader := goExec(leaderCtx, q, stmt)
		<-inner.started
		follower := joinFollower(context.Background(), q, stmt)

		require.ErrorIs(t, receive(t, leader).err, context.DeadlineExceeded)
		r := receive(t, follower)
		require.NoError(t, r.err)
		require.Equal(t, []string{"doc:1"}, r.ids)
		require.EqualValues(t, 2, inner.calls.Load(), "the follower leads one retry, which has no deadline")
	})
}

// The shared statement recovers a panic, so the request keeps using its bounded reader afterwards.
func TestSingleflightQuerierPanicReleasesBoundedSlot(t *testing.T) {
	inner := newSFInner(func(_ context.Context, call int32) (adapter.Rows, error) {
		if call == 1 {
			panic("renderer bug")
		}
		return &driverRows{data: [][]any{{"doc:1"}}}, nil
	})
	ds := mocks.NewMockOpenFGADatastore(gomock.NewController(t))
	ds.EXPECT().Querier(gomock.Any()).Return(inner).AnyTimes()
	bounded := NewBoundedTupleReader(ds, &Operation{Method: apimethod.Check, Concurrency: 1})
	q := NewSingleflightTupleReader(bounded, &singleflight.Group{}, time.Second).Querier(unspecified)

	require.ErrorContains(t, execStrings(context.Background(), q, sfStmt("a")).err, "renderer bug")

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r := execStrings(ctx, q, sfStmt("b"))
	require.NoError(t, r.err, "the panicking statement's slot was released")
	require.Equal(t, []string{"doc:1"}, r.ids)
}
