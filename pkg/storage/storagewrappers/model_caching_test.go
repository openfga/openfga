package storagewrappers

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"golang.org/x/sync/errgroup"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/internal/mocks"
	"github.com/openfga/openfga/pkg/storage"
	"github.com/openfga/openfga/pkg/storage/cache/keys"
	"github.com/openfga/openfga/pkg/typesystem"
)

func TestReadAuthorizationModel(t *testing.T) {
	ctx := context.Background()
	t.Cleanup(func() {
		goleak.VerifyNone(t)
	})
	mockController := gomock.NewController(t)
	mockController.Finish()

	mockDatastore := mocks.NewMockOpenFGADatastore(mockController)
	cachingBackend, err := NewCachedOpenFGADatastore(mockDatastore, 5)
	require.NoError(t, err)
	t.Cleanup(cachingBackend.Close)
	model := &openfgav1.AuthorizationModel{
		Id:            ulid.Make().String(),
		SchemaVersion: typesystem.SchemaVersion1_1,
		TypeDefinitions: []*openfgav1.TypeDefinition{
			{
				Type: "documents",
				Relations: map[string]*openfgav1.Userset{
					"admin": typesystem.This(),
				},
			},
		},
	}
	storeID := ulid.Make().String()
	gomock.InOrder(
		mockDatastore.EXPECT().WriteAuthorizationModel(gomock.Any(), storeID, gomock.Any()).Times(1).Return(nil),
		mockDatastore.EXPECT().ReadAuthorizationModel(gomock.Any(), storeID, model.GetId()).Times(1).Return(model, nil),
		mockDatastore.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Times(1).Return(model, nil),
		mockDatastore.EXPECT().Close().Times(1),
	)

	err = cachingBackend.WriteAuthorizationModel(ctx, storeID, model)
	require.NoError(t, err)

	// Check that first hit to cache -> miss.
	gotModel, err := cachingBackend.ReadAuthorizationModel(ctx, storeID, model.GetId())
	require.NoError(t, err)
	require.Equal(t, model, gotModel)

	// Check what's stored inside the cache.
	modelKey := ModelCacheKey(storeID, model.GetId())
	cachedModel := cachingBackend.cache.Get(modelKey)
	require.NotNil(t, cachedModel)
	require.Equal(t, model, cachedModel.AuthorizationModel)

	// Check that second hit to cache -> hit.
	gotModel, err = cachingBackend.ReadAuthorizationModel(ctx, storeID, model.GetId())
	require.NoError(t, err)
	require.Equal(t, model, gotModel)

	// ensure find latest authorization model will get hte latest model
	latestModel, err := cachingBackend.FindLatestAuthorizationModel(ctx, storeID)
	require.NoError(t, err)
	require.Equal(t, model, latestModel)
}

func TestSingleFlightFindLatestAuthorizationModel(t *testing.T) {
	const numGoroutines = 2

	t.Cleanup(func() {
		goleak.VerifyNone(t)
	})
	mockController := gomock.NewController(t)
	mockController.Finish()

	mockDatastore := mocks.NewMockOpenFGADatastore(mockController)
	cachingBackend, err := NewCachedOpenFGADatastore(mockDatastore, 5)
	require.NoError(t, err)
	t.Cleanup(cachingBackend.Close)
	model := &openfgav1.AuthorizationModel{
		Id:            ulid.Make().String(),
		SchemaVersion: typesystem.SchemaVersion1_1,
		TypeDefinitions: []*openfgav1.TypeDefinition{
			{
				Type: "documents",
				Relations: map[string]*openfgav1.Userset{
					"admin": typesystem.This(),
				},
			},
		},
	}

	storeID := ulid.Make().String()
	gomock.InOrder(
		mockDatastore.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).DoAndReturn(
			func(ctx context.Context, storeID string) (*openfgav1.AuthorizationModel, error) {
				time.Sleep(1 * time.Second)
				return model, nil
			}).Times(1),
		mockDatastore.EXPECT().Close().Times(1),
	)

	var wg errgroup.Group
	for i := 0; i < numGoroutines; i++ {
		wg.Go(func() error {
			latestModel, err := cachingBackend.FindLatestAuthorizationModel(context.Background(), storeID)
			if err != nil {
				return err
			}
			require.NoError(t, err)
			require.Equal(t, model, latestModel)
			return nil
		})
	}
	err = wg.Wait()
	require.NoError(t, err)
}

func newLatestTestModel() *openfgav1.AuthorizationModel {
	return &openfgav1.AuthorizationModel{
		Id:            ulid.Make().String(),
		SchemaVersion: typesystem.SchemaVersion1_1,
		TypeDefinitions: []*openfgav1.TypeDefinition{
			{Type: "document", Relations: map[string]*openfgav1.Userset{"viewer": typesystem.This()}},
		},
	}
}

func newLatestTestBackend(t *testing.T, ttl time.Duration) (*mocks.MockOpenFGADatastore, *cachedOpenFGADatastore) {
	t.Helper()
	ctrl := gomock.NewController(t)
	inner := mocks.NewMockOpenFGADatastore(ctrl)
	backend, err := NewCachedOpenFGADatastore(inner, 5, WithLatestModelTTL(ttl))
	require.NoError(t, err)
	inner.EXPECT().Close().Times(1)
	t.Cleanup(backend.Close)
	return inner, backend
}

// missHookCache blocks the first miss on key until release is closed, to hold a caller between its cache check and the lookup.
type missHookCache struct {
	storage.InMemoryCache[*cachedAuthorizationModel]
	key              keys.Key
	blocked          atomic.Bool
	reached, release chan struct{}
}

func (h *missHookCache) Get(k keys.Key) *cachedAuthorizationModel {
	v := h.InMemoryCache.Get(k)
	// CompareAndSwap, not sync.Once: Once would also block the later caller until release.
	if k == h.key && v == nil && h.blocked.CompareAndSwap(false, true) {
		close(h.reached)
		<-h.release
	}
	return v
}

func TestFindLatestAuthorizationModelWithLatestModelTTL(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	ctx := context.Background()

	t.Run("hit_within_ttl_skips_inner_find_latest", func(t *testing.T) {
		storeID := ulid.Make().String()
		m1 := newLatestTestModel()
		inner, backend := newLatestTestBackend(t, time.Minute)
		inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Times(1).Return(m1, nil)

		for i := 0; i < 3; i++ {
			got, err := backend.FindLatestAuthorizationModel(ctx, storeID)
			require.NoError(t, err)
			require.Equal(t, m1.GetId(), got.GetId())
		}
	})

	t.Run("call_after_ttl_expiry_reaches_inner_again", func(t *testing.T) {
		storeID := ulid.Make().String()
		m1, m2 := newLatestTestModel(), newLatestTestModel()
		inner, backend := newLatestTestBackend(t, 50*time.Millisecond)
		var calls atomic.Int32
		inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).AnyTimes().DoAndReturn(
			func(context.Context, string) (*openfgav1.AuthorizationModel, error) {
				if calls.Add(1) == 1 {
					return m1, nil
				}
				return m2, nil
			})
		inner.EXPECT().ReadAuthorizationModel(gomock.Any(), storeID, m2.GetId()).AnyTimes().Return(m2, nil)

		got, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.NoError(t, err)
		require.Equal(t, m1.GetId(), got.GetId())

		require.Eventually(t, func() bool {
			got, err := backend.FindLatestAuthorizationModel(ctx, storeID)
			return err == nil && got.GetId() == m2.GetId()
		}, 10*time.Second, 20*time.Millisecond)
		require.Equal(t, int32(2), calls.Load())
	})

	t.Run("zero_ttl_never_caches", func(t *testing.T) {
		storeID := ulid.Make().String()
		m1, m2 := newLatestTestModel(), newLatestTestModel()
		inner, backend := newLatestTestBackend(t, 0)
		gomock.InOrder(
			inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Return(m1, nil),
			inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Return(m2, nil),
		)

		got, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.NoError(t, err)
		require.Equal(t, m1.GetId(), got.GetId())
		got, err = backend.FindLatestAuthorizationModel(ctx, storeID)
		require.NoError(t, err)
		require.Equal(t, m2.GetId(), got.GetId())
	})

	t.Run("hit_survives_model_entry_eviction", func(t *testing.T) {
		storeID := ulid.Make().String()
		m1 := newLatestTestModel()
		inner, backend := newLatestTestBackend(t, time.Minute)
		// no inner ReadAuthorizationModel expectation: an inner read fails the test
		inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Times(1).Return(m1, nil)

		_, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.NoError(t, err)
		backend.cache.Delete(ModelCacheKey(storeID, m1.GetId()))

		got, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.NoError(t, err)
		require.Equal(t, m1.GetId(), got.GetId())
	})

	t.Run("miss_warms_read_authorization_model", func(t *testing.T) {
		storeID := ulid.Make().String()
		m1 := newLatestTestModel()
		inner, backend := newLatestTestBackend(t, time.Minute)
		inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Times(1).Return(m1, nil)
		// no inner ReadAuthorizationModel expectation: an inner read fails the test

		_, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.NoError(t, err)
		got, err := backend.ReadAuthorizationModel(ctx, storeID, m1.GetId())
		require.NoError(t, err)
		require.Equal(t, m1.GetId(), got.GetId())
	})

	t.Run("write_authorization_model_invalidates_latest_model", func(t *testing.T) {
		storeID := ulid.Make().String()
		m1, m2 := newLatestTestModel(), newLatestTestModel()
		inner, backend := newLatestTestBackend(t, time.Minute)
		gomock.InOrder(
			inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Return(m1, nil),
			inner.EXPECT().WriteAuthorizationModel(gomock.Any(), storeID, m2).Return(nil),
			inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Return(m2, nil),
		)

		_, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.NoError(t, err)
		require.NoError(t, backend.WriteAuthorizationModel(ctx, storeID, m2))
		got, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.NoError(t, err)
		require.Equal(t, m2.GetId(), got.GetId())
	})

	t.Run("failed_write_still_invalidates_latest_model", func(t *testing.T) {
		// a write can commit and still return an error (e.g. timeout after commit)
		storeID := ulid.Make().String()
		m1, m2 := newLatestTestModel(), newLatestTestModel()
		errWrite := errors.New("write failed")
		inner, backend := newLatestTestBackend(t, time.Minute)
		gomock.InOrder(
			inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Return(m1, nil),
			inner.EXPECT().WriteAuthorizationModel(gomock.Any(), storeID, m2).Return(errWrite),
			inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Return(m2, nil),
		)

		_, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.NoError(t, err)
		require.ErrorIs(t, backend.WriteAuthorizationModel(ctx, storeID, m2), errWrite)
		got, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.NoError(t, err)
		require.Equal(t, m2.GetId(), got.GetId())
	})

	t.Run("write_during_inflight_miss_is_not_cached", func(t *testing.T) {
		storeID := ulid.Make().String()
		m1, m2 := newLatestTestModel(), newLatestTestModel()
		inner, backend := newLatestTestBackend(t, time.Minute)
		started, release := make(chan struct{}), make(chan struct{})
		gomock.InOrder(
			inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).DoAndReturn(
				func(context.Context, string) (*openfgav1.AuthorizationModel, error) {
					close(started)
					<-release
					return m1, nil
				}),
			inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Return(m2, nil),
		)
		inner.EXPECT().WriteAuthorizationModel(gomock.Any(), storeID, m2).Return(nil)

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := backend.FindLatestAuthorizationModel(ctx, storeID)
			assert.NoError(t, err)
		}()
		<-started
		require.NoError(t, backend.WriteAuthorizationModel(ctx, storeID, m2))
		close(release)
		wg.Wait()

		got, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.NoError(t, err)
		require.Equal(t, m2.GetId(), got.GetId())
	})

	t.Run("lookup_after_write_does_not_join_pre_write_lookup", func(t *testing.T) {
		storeID := ulid.Make().String()
		m1, m2 := newLatestTestModel(), newLatestTestModel()
		inner, backend := newLatestTestBackend(t, time.Minute)
		started, release := make(chan struct{}), make(chan struct{})
		gomock.InOrder(
			inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).DoAndReturn(
				func(context.Context, string) (*openfgav1.AuthorizationModel, error) {
					close(started)
					<-release
					return m1, nil
				}),
			inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Return(m2, nil),
		)
		inner.EXPECT().WriteAuthorizationModel(gomock.Any(), storeID, m2).Return(nil)

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := backend.FindLatestAuthorizationModel(ctx, storeID)
			assert.NoError(t, err)
		}()
		<-started
		require.NoError(t, backend.WriteAuthorizationModel(ctx, storeID, m2))

		// the pre-write lookup is still blocked, so only a fresh lookup can return m2
		type result struct {
			model *openfgav1.AuthorizationModel
			err   error
		}
		done := make(chan result, 1)
		go func() {
			m, err := backend.FindLatestAuthorizationModel(ctx, storeID)
			done <- result{m, err}
		}()
		joined := false
		select {
		case r := <-done:
			require.NoError(t, r.err)
			require.Equal(t, m2.GetId(), r.model.GetId())
		case <-time.After(2 * time.Second):
			joined = true
		}
		close(release)
		wg.Wait()
		if joined {
			<-done
			t.Fatal("lookup after write joined the blocked pre-write lookup")
		}
	})

	t.Run("miss_that_lost_the_race_reuses_cached_latest_model", func(t *testing.T) {
		storeID := ulid.Make().String()
		m1 := newLatestTestModel()
		inner, backend := newLatestTestBackend(t, time.Minute)
		var calls atomic.Int32
		inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).AnyTimes().DoAndReturn(
			func(context.Context, string) (*openfgav1.AuthorizationModel, error) {
				calls.Add(1)
				return m1, nil
			})
		hook := &missHookCache{
			InMemoryCache: backend.cache,
			key:           LatestModelCacheKey(storeID),
			reached:       make(chan struct{}),
			release:       make(chan struct{}),
		}
		backend.cache = hook

		// B observes a miss, then stalls until A's lookup has finished and filled the cache.
		done := make(chan error, 1)
		go func() {
			_, err := backend.FindLatestAuthorizationModel(ctx, storeID)
			done <- err
		}()
		<-hook.reached
		_, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.NoError(t, err)
		close(hook.release)
		require.NoError(t, <-done)

		require.Equal(t, int32(1), calls.Load())
	})

	t.Run("write_to_another_store_does_not_suppress_caching", func(t *testing.T) {
		storeA, storeB := ulid.Make().String(), ulid.Make().String()
		m1, mB := newLatestTestModel(), newLatestTestModel()
		inner, backend := newLatestTestBackend(t, time.Minute)
		started, release := make(chan struct{}), make(chan struct{})
		inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeA).Times(1).DoAndReturn(
			func(context.Context, string) (*openfgav1.AuthorizationModel, error) {
				close(started)
				<-release
				return m1, nil
			})
		inner.EXPECT().WriteAuthorizationModel(gomock.Any(), storeB, mB).Return(nil)

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := backend.FindLatestAuthorizationModel(ctx, storeA)
			assert.NoError(t, err)
		}()
		<-started
		require.NoError(t, backend.WriteAuthorizationModel(ctx, storeB, mB))
		close(release)
		wg.Wait()

		// store A's lookup must still have been cached: a second call makes no inner call
		got, err := backend.FindLatestAuthorizationModel(ctx, storeA)
		require.NoError(t, err)
		require.Equal(t, m1.GetId(), got.GetId())
	})

	t.Run("zero_type_model_is_not_cached", func(t *testing.T) {
		storeID := ulid.Make().String()
		empty := &openfgav1.AuthorizationModel{Id: ulid.Make().String(), SchemaVersion: typesystem.SchemaVersion1_1}
		inner, backend := newLatestTestBackend(t, time.Minute)
		inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Return(empty, nil)
		// the storage contract: reading a zero-type model must return ErrNotFound
		inner.EXPECT().ReadAuthorizationModel(gomock.Any(), storeID, empty.GetId()).Return(nil, storage.ErrNotFound)

		_, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.NoError(t, err)
		_, err = backend.ReadAuthorizationModel(ctx, storeID, empty.GetId())
		require.ErrorIs(t, err, storage.ErrNotFound)
	})

	t.Run("generation_state_is_released_after_lookups", func(t *testing.T) {
		inner, backend := newLatestTestBackend(t, time.Minute)
		found, missing := newLatestTestModel(), []string{}
		inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
			func(_ context.Context, storeID string) (*openfgav1.AuthorizationModel, error) {
				for _, m := range missing {
					if m == storeID {
						return nil, storage.ErrNotFound
					}
				}
				return found, nil
			})
		for i := 0; i < 50; i++ {
			missing = append(missing, ulid.Make().String())
			_, err := backend.FindLatestAuthorizationModel(ctx, missing[i])
			require.ErrorIs(t, err, storage.ErrNotFound)
			_, err = backend.FindLatestAuthorizationModel(ctx, ulid.Make().String())
			require.NoError(t, err)
		}

		backend.genMu.Lock()
		defer backend.genMu.Unlock()
		require.Empty(t, backend.gens)
	})

	t.Run("not_found_is_not_cached", func(t *testing.T) {
		storeID := ulid.Make().String()
		m1 := newLatestTestModel()
		inner, backend := newLatestTestBackend(t, time.Minute)
		gomock.InOrder(
			inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Return(nil, storage.ErrNotFound),
			inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Return(m1, nil),
		)

		_, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.ErrorIs(t, err, storage.ErrNotFound)
		got, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.NoError(t, err)
		require.Equal(t, m1.GetId(), got.GetId())
	})

	t.Run("other_error_is_not_cached", func(t *testing.T) {
		storeID := ulid.Make().String()
		m1 := newLatestTestModel()
		errBoom := errors.New("boom")
		inner, backend := newLatestTestBackend(t, time.Minute)
		gomock.InOrder(
			inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Return(nil, errBoom),
			inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Return(m1, nil),
		)

		_, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.ErrorIs(t, err, errBoom)
		got, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.NoError(t, err)
		require.Equal(t, m1.GetId(), got.GetId())
	})

	t.Run("concurrent_misses_make_one_inner_call", func(t *testing.T) {
		storeID := ulid.Make().String()
		m1 := newLatestTestModel()
		inner, backend := newLatestTestBackend(t, time.Minute)
		inner.EXPECT().FindLatestAuthorizationModel(gomock.Any(), storeID).Times(1).DoAndReturn(
			func(context.Context, string) (*openfgav1.AuthorizationModel, error) {
				time.Sleep(200 * time.Millisecond)
				return m1, nil
			})

		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				got, err := backend.FindLatestAuthorizationModel(ctx, storeID)
				assert.NoError(t, err)
				assert.Equal(t, m1.GetId(), got.GetId())
			}()
		}
		wg.Wait()

		// the follow-up must be served from the ID cache, not the inner datastore
		got, err := backend.FindLatestAuthorizationModel(ctx, storeID)
		require.NoError(t, err)
		require.Equal(t, m1.GetId(), got.GetId())
	})
}
