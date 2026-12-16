package shared

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"golang.org/x/sync/singleflight"
	"google.golang.org/protobuf/types/known/timestamppb"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/internal/cachecontroller"
	mockstorage "github.com/openfga/openfga/internal/mocks"
	"github.com/openfga/openfga/pkg/server/config"
	"github.com/openfga/openfga/pkg/storage"
	"github.com/openfga/openfga/pkg/storage/cache/keys"
	"github.com/openfga/openfga/pkg/tuple"
)

func TestSharedDatastoreResources(t *testing.T) {
	sharedCtx := context.Background()
	sharedSf := &singleflight.Group{}
	mockController := gomock.NewController(t)
	defer mockController.Finish()

	mockDatastore := mockstorage.NewMockOpenFGADatastore(mockController)

	t.Run("without", func(t *testing.T) {
		settings := config.CacheSettings{}
		s, err := NewSharedDatastoreResources(sharedCtx, sharedSf, mockDatastore, settings)
		require.NoError(t, err)
		t.Cleanup(s.Close)

		require.Equal(t, sharedCtx, s.ServerCtx)
		require.Equal(t, sharedSf, s.SingleflightGroup)
		require.Nil(t, s.CheckCache)
		require.NotNil(t, s.WaitGroup)
		require.NotNil(t, s.CacheController)
		_, ok := s.CacheController.(*cachecontroller.NoopCacheController)
		require.True(t, ok)
	})

	t.Run("with_cache", func(t *testing.T) {
		settings := config.CacheSettings{
			CheckCacheLimit:           1,
			CheckIteratorCacheEnabled: true,
		}

		s, err := NewSharedDatastoreResources(sharedCtx, sharedSf, mockDatastore, settings)
		require.NoError(t, err)
		t.Cleanup(s.Close)

		require.NotNil(t, s.CheckCache)
		require.NotNil(t, s.ShadowCheckCache)
	})

	t.Run("with_cache_controller", func(t *testing.T) {
		settings := config.CacheSettings{
			CheckCacheLimit:           1,
			CheckIteratorCacheEnabled: true,
			CacheControllerEnabled:    true,
		}

		s, err := NewSharedDatastoreResources(sharedCtx, sharedSf, mockDatastore, settings)
		require.NoError(t, err)
		t.Cleanup(s.Close)

		require.NotNil(t, s.CacheController)
		require.NotNil(t, s.ShadowCacheController)
		_, ok := s.CacheController.(*cachecontroller.InMemoryCacheController)
		require.True(t, ok)
	})

	t.Run("with_shadow_cache", func(t *testing.T) {
		settings := config.CacheSettings{
			CheckCacheLimit:           1,
			CheckIteratorCacheEnabled: true,
		}

		s, err := NewSharedDatastoreResources(sharedCtx, sharedSf, mockDatastore, settings)
		require.NoError(t, err)
		t.Cleanup(s.Close)

		require.NotNil(t, s.ShadowCheckCache)
		require.NotEqual(t, s.CheckCache, s.ShadowCheckCache)
	})

	t.Run("with_shadow_cache_controller", func(t *testing.T) {
		settings := config.CacheSettings{
			CheckCacheLimit:           1,
			CheckIteratorCacheEnabled: true,
			CacheControllerEnabled:    true,
		}

		s, err := NewSharedDatastoreResources(sharedCtx, sharedSf, mockDatastore, settings)
		require.NoError(t, err)
		t.Cleanup(s.Close)

		require.NotNil(t, s.ShadowCacheController)
		_, ok := s.ShadowCacheController.(*cachecontroller.InMemoryCacheController)
		require.True(t, ok)
		require.NotEqual(t, s.CacheController, s.ShadowCacheController)
	})

	t.Run("with_custom_logger", func(t *testing.T) {
		settings := config.CacheSettings{
			CheckCacheLimit:           1,
			CheckIteratorCacheEnabled: true,
			CacheControllerEnabled:    true,
		}

		mockLogger := mockstorage.NewMockLogger(mockController)

		s, err := NewSharedDatastoreResources(sharedCtx, sharedSf, mockDatastore, settings,
			WithLogger(mockLogger))
		require.NoError(t, err)
		t.Cleanup(s.Close)

		require.Equal(t, mockLogger, s.Logger)
	})

	t.Run("with_custom_cache_controller", func(t *testing.T) {
		settings := config.CacheSettings{
			CheckCacheLimit:           1,
			CheckIteratorCacheEnabled: true,
			CacheControllerEnabled:    true, // Enables cache controller creation, but should not overwrite custom one
		}

		customController := mockstorage.NewMockCacheController(mockController)

		s, err := NewSharedDatastoreResources(sharedCtx, sharedSf, mockDatastore, settings,
			WithCacheController(customController))
		require.NoError(t, err)
		t.Cleanup(s.Close)

		require.Equal(t, customController, s.CacheController)
	})

	t.Run("with_custom_shadow_cache_controller", func(t *testing.T) {
		settings := config.CacheSettings{
			CheckCacheLimit:           1,
			CheckIteratorCacheEnabled: true,
			CacheControllerEnabled:    true, // Enables shadow controller creation, but should not overwrite custom one
		}

		customShadowController := mockstorage.NewMockCacheController(mockController)

		s, err := NewSharedDatastoreResources(sharedCtx, sharedSf, mockDatastore, settings,
			WithShadowCacheController(customShadowController))
		require.NoError(t, err)
		t.Cleanup(s.Close)

		require.Equal(t, customShadowController, s.ShadowCacheController)
	})

	t.Run("invalidation_markers_outlive_list_objects_iterators", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		ds := mockstorage.NewMockOpenFGADatastore(ctrl)
		cache := mockstorage.NewMockInMemoryCache[any](ctrl)

		settings := config.CacheSettings{
			CheckCacheLimit:                    1,
			CheckIteratorCacheEnabled:          true,
			CheckIteratorCacheTTL:              10 * time.Second,
			ListObjectsIteratorCacheEnabled:    true,
			ListObjectsIteratorCacheMaxResults: 1,
			ListObjectsIteratorCacheTTL:        60 * time.Second,
			CacheTTLJitterPercentage:           10,
			CacheControllerEnabled:             true,
		}

		storeID := "store"
		objectRelationKey := storage.InvalidIteratorByObjectRelationCacheKey(storeID, "doc:1", "viewer")
		userObjectTypeKey := storage.InvalidIteratorByUserObjectTypeCacheKey(storeID, "user:jon", "doc")
		markerTTLs := make(chan time.Duration, 2)

		cache.EXPECT().Get(gomock.Any()).AnyTimes().Return(nil)
		cache.EXPECT().Set(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().Do(func(key keys.Key, _ any, ttl time.Duration) {
			if key == objectRelationKey || key == userObjectTypeKey {
				markerTTLs <- ttl
			}
		})
		cache.EXPECT().Stop().AnyTimes()
		// The newest change is recent and the oldest is beyond every iterator TTL, forcing a partial invalidation.
		ds.EXPECT().ReadChanges(gomock.Any(), storeID, gomock.Any(), gomock.Any()).Return([]*openfgav1.TupleChange{
			{
				TupleKey:  tuple.NewTupleKey("doc:1", "viewer", "user:jon"),
				Operation: openfgav1.TupleOperation_TUPLE_OPERATION_DELETE,
				Timestamp: timestamppb.New(time.Now().Add(-1 * time.Second)),
			},
			{
				TupleKey:  tuple.NewTupleKey("doc:2", "viewer", "user:jon"),
				Operation: openfgav1.TupleOperation_TUPLE_OPERATION_WRITE,
				Timestamp: timestamppb.New(time.Now().Add(-5 * time.Minute)),
			},
		}, "", nil)

		s, err := NewSharedDatastoreResources(sharedCtx, sharedSf, ds, settings, WithCheckCache(cache))
		require.NoError(t, err)
		t.Cleanup(s.Close)

		s.CacheController.InvalidateIfNeeded(context.Background(), storeID)

		for range 2 {
			select {
			case ttl := <-markerTTLs:
				require.GreaterOrEqual(t, ttl, 66*time.Second)
			case <-time.After(5 * time.Second):
				require.FailNow(t, "invalidation marker was not written")
			}
		}
	})
}
