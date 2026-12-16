package postgres

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"

	"github.com/openfga/openfga/pkg/storage"
	"github.com/openfga/openfga/pkg/storage/sqlcommon"
	storagefixtures "github.com/openfga/openfga/pkg/testfixtures/storage"
	tupleUtils "github.com/openfga/openfga/pkg/tuple"
)

// cancelReadConn triggers one test action at an actual socket read.
type cancelReadConn struct {
	net.Conn
	onRead <-chan func()
}

// Read runs the queued action after the query has reached socket I/O.
func (c *cancelReadConn) Read(b []byte) (int, error) {
	select {
	case action := <-c.onRead:
		action()
	default:
	}
	return c.Conn.Read(b)
}

// TestReadUserTupleCancellation verifies that cancelled in-flight reads finish,
// preserve the caller's error, and reuse their connection unless a deadline expires.
func TestReadUserTupleCancellation(t *testing.T) {
	for _, tc := range []struct {
		name, object                    string
		cold, blocked, expire, deadline bool
	}{
		{name: "existing", object: "document:1"},
		{name: "missing", object: "document:missing"},
		{name: "existing_during_prepare", object: "document:1", cold: true},
		{name: "missing_during_prepare", object: "document:missing", cold: true},
		{name: "cancelled_with_deadline", object: "document:1", deadline: true},
		{name: "blocked_beyond_former_grace", object: "document:1", blocked: true},
		{name: "deadline_expired", object: "document:1", blocked: true, expire: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			uri := storagefixtures.RunDatastoreTestContainer(t, "postgres").GetConnectionURI(true)
			cfg := sqlcommon.NewConfig()
			poolCfg, err := parseConfig(uri, false, cfg)
			require.NoError(t, err)
			poolCfg.MaxConns = 1
			poolCfg.ShouldPing = func(context.Context, pgxpool.ShouldPingParams) bool { return false }
			onRead := make(chan func(), 1)
			dial := poolCfg.ConnConfig.DialFunc
			poolCfg.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
				conn, err := dial(ctx, network, address)
				if err != nil {
					return nil, err
				}
				return &cancelReadConn{Conn: conn, onRead: onRead}, nil
			}
			pool, err := pgxpool.NewWithConfig(t.Context(), poolCfg)
			require.NoError(t, err)
			ds, err := NewWithDB(pool, nil, cfg)
			require.NoError(t, err)
			defer ds.Close()
			store := ulid.Make().String()
			tk := tupleUtils.NewTupleKey("document:1", "viewer", "user:anne")
			require.NoError(t, ds.Write(t.Context(), store, nil, storage.Writes{tk}))
			filter := storage.ReadUserTupleFilter{Object: tk.GetObject(), Relation: tk.GetRelation(), User: tk.GetUser()}
			if !tc.cold {
				_, err = ds.ReadUserTuple(t.Context(), store, filter, storage.ReadUserTupleOptions{})
				require.NoError(t, err)
			}
			connections := pool.Stat().NewConnsCount()
			var tx pgx.Tx
			if tc.blocked {
				locker, err := pgx.Connect(t.Context(), uri)
				require.NoError(t, err)
				defer locker.Close(t.Context())
				tx, err = locker.Begin(t.Context())
				require.NoError(t, err)
				defer tx.Rollback(t.Context())
				_, err = tx.Exec(t.Context(), "LOCK TABLE tuple IN ACCESS EXCLUSIVE MODE")
				require.NoError(t, err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.expire || tc.deadline {
				budget := 5 * time.Second
				if tc.expire {
					budget = 100 * time.Millisecond
				}
				deadlineCtx, cancelDeadline := context.WithTimeout(ctx, budget)
				defer cancelDeadline()
				ctx = deadlineCtx
			}
			hookDone := make(chan error, 1)
			onRead <- func() {
				if tc.expire {
					<-ctx.Done()
				} else {
					cancel()
				}
				var unlockErr error
				if tc.blocked && !tc.expire {
					// Keep the server query locked beyond the former 25 ms socket grace.
					// This delay models slow I/O; hookDone synchronises the assertions.
					time.Sleep(50 * time.Millisecond)
					unlockErr = tx.Rollback(t.Context())
				}
				hookDone <- unlockErr
			}
			filter.Object = tc.object
			_, err = ds.ReadUserTuple(ctx, store, filter, storage.ReadUserTupleOptions{})
			wantErr := context.Canceled
			if tc.expire {
				wantErr = context.DeadlineExceeded
			}
			require.ErrorIs(t, err, wantErr)
			select {
			case hookErr := <-hookDone:
				require.NoError(t, hookErr)
			case <-time.After(time.Second):
				t.Fatal("query did not reach the socket-read hook")
			}
			if tc.expire {
				require.NoError(t, tx.Rollback(t.Context()))
				connections++
			}
			require.Eventually(t, func() bool { return pool.Stat().AcquiredConns() == 0 }, time.Second, time.Millisecond, "the lookup must release its connection on cancellation")
			filter.Object = tk.GetObject()
			got, err := ds.ReadUserTuple(t.Context(), store, filter, storage.ReadUserTupleOptions{})
			require.NoError(t, err)
			require.Equal(t, tk, got.GetKey())
			require.Equal(t, connections, pool.Stat().NewConnsCount())
		})
	}
}

// acquireTrace exposes the pool acquisition boundary without timing sleeps.
type acquireTrace struct{ started chan struct{} }

func (a *acquireTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}
func (a *acquireTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// TraceAcquireStart signals that a lookup has entered pool acquisition.
func (a *acquireTrace) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	select {
	case a.started <- struct{}{}:
	default:
	}
	return ctx
}
func (a *acquireTrace) TraceAcquireEnd(context.Context, *pgxpool.Pool, pgxpool.TraceAcquireEndData) {}

// TestReadUserTupleAcquireCancellation keeps the pool saturated until the caller
// has returned, proving cancellation and deadlines still bound connection acquisition.
func TestReadUserTupleAcquireCancellation(t *testing.T) {
	for _, expire := range []bool{false, true} {
		name := "cancelled"
		if expire {
			name = "deadline_expired"
		}
		t.Run(name, func(t *testing.T) {
			uri := storagefixtures.RunDatastoreTestContainer(t, "postgres").GetConnectionURI(true)
			cfg := sqlcommon.NewConfig()
			poolCfg, err := parseConfig(uri, false, cfg)
			require.NoError(t, err)
			poolCfg.MaxConns = 1
			started := make(chan struct{}, 1)
			poolCfg.ConnConfig.Tracer = &acquireTrace{started: started}
			pool, err := pgxpool.NewWithConfig(t.Context(), poolCfg)
			require.NoError(t, err)
			ds, err := NewWithDB(pool, nil, cfg)
			require.NoError(t, err)
			defer ds.Close()
			held, err := pool.Acquire(t.Context())
			require.NoError(t, err)
			defer held.Release()
			<-started // Discard the notification for the deliberately held connection.
			budget := 5 * time.Second
			if expire {
				budget = 100 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(t.Context(), budget)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := ds.ReadUserTuple(ctx, ulid.Make().String(), storage.ReadUserTupleFilter{Object: "document:1", Relation: "viewer", User: "user:anne"}, storage.ReadUserTupleOptions{})
				done <- err
			}()
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("lookup did not attempt pool acquisition")
			}
			wantErr := context.Canceled
			if expire {
				wantErr = context.DeadlineExceeded
			} else {
				cancel()
			}
			select {
			case err := <-done:
				require.ErrorIs(t, err, wantErr)
			case <-time.After(time.Second):
				t.Fatal("cancelled lookup remained blocked waiting for the pool")
			}
			require.EqualValues(t, 1, pool.Stat().AcquiredConns(), "only the deliberately held connection may remain acquired")
		})
	}
}
