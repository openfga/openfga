package storagewrappers

import (
	"context"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/pkg/storage"
	"github.com/openfga/openfga/pkg/storage/cache/keys"
)

const ttl = time.Hour * 168

var (
	_ storage.OpenFGADatastore = (*cachedOpenFGADatastore)(nil)
	_ storage.CacheItem        = (*cachedAuthorizationModel)(nil)
)

// cachedAuthorizationModel is a model cache entry. ID-keyed entries are created filled; a latest-model entry is registered
// empty before the datastore read and filled afterwards, so a lookup that predates a write can only fill an entry
// the write already removed.
type cachedAuthorizationModel struct {
	model atomic.Pointer[openfgav1.AuthorizationModel]
}

func newCachedAuthorizationModel(model *openfgav1.AuthorizationModel) *cachedAuthorizationModel {
	entry := &cachedAuthorizationModel{}
	entry.model.Store(model)
	return entry
}

// CacheEntityType is one label for both entry kinds: the cache publishes its total size per label.
func (c *cachedAuthorizationModel) CacheEntityType() string {
	return "authz_model"
}

type cachedOpenFGADatastore struct {
	storage.OpenFGADatastore
	lookupGroup singleflight.Group
	cache       storage.InMemoryCache[*cachedAuthorizationModel]

	latestModelTTL time.Duration
}

// CachedOpenFGADatastoreOption configures [NewCachedOpenFGADatastore].
type CachedOpenFGADatastoreOption func(*cachedOpenFGADatastore)

// WithLatestModelTTL remembers each store's latest authorization model for ttl, so
// FindLatestAuthorizationModel avoids a datastore round trip while the entry is fresh.
// A ttl <= 0 disables it. WriteAuthorizationModel invalidates the entry on this node only; for the
// staleness this allows elsewhere, see the Latest Authorization Model Cache section of docs/caching.md.
func WithLatestModelTTL(ttl time.Duration) CachedOpenFGADatastoreOption {
	return func(c *cachedOpenFGADatastore) {
		c.latestModelTTL = ttl
	}
}

// NewCachedOpenFGADatastore returns a wrapper over a datastore that caches up to maxSize
// [*openfgav1.AuthorizationModel] on every call to storage.ReadAuthorizationModel.
// It caches with unlimited TTL because models are immutable. It uses LRU for eviction.
func NewCachedOpenFGADatastore(inner storage.OpenFGADatastore, maxSize int, opts ...CachedOpenFGADatastoreOption) (*cachedOpenFGADatastore, error) {
	cache, err := storage.NewInMemoryLRUCache[*cachedAuthorizationModel](storage.WithMaxCacheSize[*cachedAuthorizationModel](int64(maxSize)))
	if err != nil {
		return nil, err
	}
	c := &cachedOpenFGADatastore{
		OpenFGADatastore: inner,
		cache:            *cache,
	}
	for _, opt := range opts {
		opt(c)
	}

	return c, nil
}

// ModelCacheKeyPrefix is the literal prefix every cached authorization model
// entry written by cachedOpenFGADatastore uses.
const ModelCacheKeyPrefix = "MODEL"

// ModelCacheKey returns the canonical cache key the model-caching datastore
// writes/reads for (storeID, modelID). Exported so callers and tests can
// reference the same key the datastore writes without duplicating its
// construction.
func ModelCacheKey(storeID, modelID string) keys.Key {
	b := keys.GetBuilder()
	defer b.Close()

	b.EncodeString(ModelCacheKeyPrefix)
	b.EncodeString(storeID)
	b.EncodeString(modelID)
	return b.Key()
}

// LatestModelCacheKeyPrefix is the literal prefix of every cached latest-model entry.
const LatestModelCacheKeyPrefix = "LATEST_MODEL"

// LatestModelCacheKey returns the cache key under which storeID's latest model is stored.
func LatestModelCacheKey(storeID string) keys.Key {
	b := keys.GetBuilder()
	defer b.Close()

	b.EncodeString(LatestModelCacheKeyPrefix)
	b.EncodeString(storeID)
	return b.Key()
}

// ReadAuthorizationModel reads the model corresponding to store and model ID.
func (c *cachedOpenFGADatastore) ReadAuthorizationModel(ctx context.Context, storeID, modelID string) (*openfgav1.AuthorizationModel, error) {
	cacheKey := ModelCacheKey(storeID, modelID)
	cachedEntry := c.cache.Get(cacheKey)

	if cachedEntry != nil {
		return cachedEntry.model.Load(), nil
	}

	model, err := c.OpenFGADatastore.ReadAuthorizationModel(ctx, storeID, modelID)
	if err != nil {
		return nil, err
	}

	c.cache.Set(cacheKey, newCachedAuthorizationModel(model), ttl) // These are immutable, once created, there cannot be edits, therefore they can be cached without ttl.

	return model, nil
}

// cachedLatestModel returns the store's remembered latest model, if any.
func (c *cachedOpenFGADatastore) cachedLatestModel(storeID string) (*openfgav1.AuthorizationModel, bool) {
	entry := c.cache.Get(LatestModelCacheKey(storeID))
	if entry == nil {
		return nil, false
	}
	model := entry.model.Load()
	return model, model != nil
}

// FindLatestAuthorizationModel see [storage.AuthorizationModelReadBackend].FindLatestAuthorizationModel.
func (c *cachedOpenFGADatastore) FindLatestAuthorizationModel(ctx context.Context, storeID string) (*openfgav1.AuthorizationModel, error) {
	// A zero TTL means "never expires" to the cache, so TTL <= 0 must bypass it entirely.
	enabled := c.latestModelTTL > 0
	if enabled {
		if model, ok := c.cachedLatestModel(storeID); ok {
			return model, nil
		}
	}

	v, err, _ := c.lookupGroup.Do("FindLatestAuthorizationModel:"+storeID, func() (interface{}, error) {
		if !enabled {
			return c.OpenFGADatastore.FindLatestAuthorizationModel(ctx, storeID)
		}

		// A caller that missed above may only reach here after an earlier flight already filled the cache.
		if model, ok := c.cachedLatestModel(storeID); ok {
			return model, nil
		}

		// Registered before the read: a write's Delete after this point orphans the entry, and one before it means the read below is fresh.
		key := LatestModelCacheKey(storeID)
		entry := c.cache.Get(key)
		if entry == nil {
			entry = &cachedAuthorizationModel{}
			c.cache.Set(key, entry, c.latestModelTTL)
		}

		model, err := c.OpenFGADatastore.FindLatestAuthorizationModel(ctx, storeID)
		if err != nil {
			// Not cached, including ErrNotFound (a model may be written right after); the placeholder is dropped so unknown store IDs leave nothing behind.
			if c.cache.Get(key) == entry {
				c.cache.Delete(key)
			}
			return nil, err
		}

		// Deliberately not also stored by model ID: legacy SQL models can carry a wrong schema version into that long-lived entry.
		entry.model.Store(model)
		return model, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*openfgav1.AuthorizationModel), nil
}

// WriteAuthorizationModel writes the model and drops the store's cached latest model.
func (c *cachedOpenFGADatastore) WriteAuthorizationModel(ctx context.Context, storeID string, model *openfgav1.AuthorizationModel) error {
	err := c.OpenFGADatastore.WriteAuthorizationModel(ctx, storeID, model)

	if c.latestModelTTL > 0 {
		// Invalidate even on error: a write can commit and still return one (e.g. timeout after commit).
		// Forget first, so no caller can join this wrapper's pre-write lookup between the two steps.
		c.lookupGroup.Forget("FindLatestAuthorizationModel:" + storeID)
		c.cache.Delete(LatestModelCacheKey(storeID))
	}
	return err
}

// Close closes the datastore and cleans up any residual resources.
func (c *cachedOpenFGADatastore) Close() {
	c.cache.Stop()
	c.OpenFGADatastore.Close()
}
