package storagewrappers

import (
	"context"
	"sync"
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

type cachedAuthorizationModel struct {
	*openfgav1.AuthorizationModel
}

func (c *cachedAuthorizationModel) CacheEntityType() string {
	return "authz_model"
}

// latestModelID is the cached ID of a store's latest authorization model; "" is a miss.
type latestModelID string

func (latestModelID) CacheEntityType() string {
	return "latest_authz_model_id"
}

type cachedOpenFGADatastore struct {
	storage.OpenFGADatastore
	lookupGroup singleflight.Group
	cache       storage.InMemoryCache[*cachedAuthorizationModel]

	latestModelIDTTL   time.Duration
	latestModelIDCache storage.InMemoryCache[latestModelID]

	// mu makes the generation check and the cache Sets in a miss atomic with a write's invalidation.
	mu  sync.Mutex
	gen uint64
}

// CachedOpenFGADatastoreOption configures [NewCachedOpenFGADatastore].
type CachedOpenFGADatastoreOption func(*cachedOpenFGADatastore)

// WithLatestModelIDTTL caches each store's latest authorization model ID for ttl, so
// FindLatestAuthorizationModel avoids a datastore round trip while the entry is fresh.
// A ttl <= 0 disables it. A successful WriteAuthorizationModel invalidates the entry on this
// node only: other nodes, and reads from a lagging replica, may return the previous latest
// model for up to ttl after a write.
func WithLatestModelIDTTL(ttl time.Duration) CachedOpenFGADatastoreOption {
	return func(c *cachedOpenFGADatastore) {
		c.latestModelIDTTL = ttl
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

	// Left nil when disabled: the cache treats a zero TTL as "never expires".
	if c.latestModelIDTTL > 0 {
		idCache, err := storage.NewInMemoryLRUCache[latestModelID](storage.WithMaxCacheSize[latestModelID](int64(maxSize)))
		if err != nil {
			cache.Stop()
			return nil, err
		}
		c.latestModelIDCache = idCache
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

// LatestModelIDCacheKeyPrefix is the literal prefix of every cached latest model ID entry.
const LatestModelIDCacheKeyPrefix = "LATEST_MODEL_ID"

// LatestModelIDCacheKey returns the cache key under which storeID's latest model ID is stored.
func LatestModelIDCacheKey(storeID string) keys.Key {
	b := keys.GetBuilder()
	defer b.Close()

	b.EncodeString(LatestModelIDCacheKeyPrefix)
	b.EncodeString(storeID)
	return b.Key()
}

// ReadAuthorizationModel reads the model corresponding to store and model ID.
func (c *cachedOpenFGADatastore) ReadAuthorizationModel(ctx context.Context, storeID, modelID string) (*openfgav1.AuthorizationModel, error) {
	cacheKey := ModelCacheKey(storeID, modelID)
	cachedEntry := c.cache.Get(cacheKey)

	if cachedEntry != nil {
		return cachedEntry.AuthorizationModel, nil
	}

	model, err := c.OpenFGADatastore.ReadAuthorizationModel(ctx, storeID, modelID)
	if err != nil {
		return nil, err
	}

	c.cache.Set(cacheKey, &cachedAuthorizationModel{model}, ttl) // These are immutable, once created, there cannot be edits, therefore they can be cached without ttl.

	return model, nil
}

// FindLatestAuthorizationModel see [storage.AuthorizationModelReadBackend].FindLatestAuthorizationModel.
func (c *cachedOpenFGADatastore) FindLatestAuthorizationModel(ctx context.Context, storeID string) (*openfgav1.AuthorizationModel, error) {
	if c.latestModelIDCache != nil {
		if id := c.latestModelIDCache.Get(LatestModelIDCacheKey(storeID)); id != "" {
			return c.readModelCoalesced(ctx, storeID, string(id))
		}
	}

	v, err, _ := c.lookupGroup.Do("FindLatestAuthorizationModel:"+storeID, func() (interface{}, error) {
		if c.latestModelIDCache == nil {
			return c.OpenFGADatastore.FindLatestAuthorizationModel(ctx, storeID)
		}

		c.mu.Lock()
		gen := c.gen
		c.mu.Unlock()

		model, err := c.OpenFGADatastore.FindLatestAuthorizationModel(ctx, storeID)
		if err != nil {
			// Not cached, including ErrNotFound: a model may be written right after and must be seen at once.
			return nil, err
		}

		// A write that landed during the lookup bumped gen; caching this result would resurrect the previous ID.
		c.mu.Lock()
		if c.gen == gen {
			c.latestModelIDCache.Set(LatestModelIDCacheKey(storeID), latestModelID(model.GetId()), c.latestModelIDTTL)
			c.cache.Set(ModelCacheKey(storeID, model.GetId()), &cachedAuthorizationModel{model}, ttl)
		}
		c.mu.Unlock()
		return model, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*openfgav1.AuthorizationModel), nil
}

// readModelCoalesced is ReadAuthorizationModel with concurrent reads of the same model sharing one datastore call.
func (c *cachedOpenFGADatastore) readModelCoalesced(ctx context.Context, storeID, modelID string) (*openfgav1.AuthorizationModel, error) {
	// Checked before singleflight, whose lock and key allocation would slow the common cache-hit path.
	if entry := c.cache.Get(ModelCacheKey(storeID, modelID)); entry != nil {
		return entry.AuthorizationModel, nil
	}

	v, err, _ := c.lookupGroup.Do("ReadAuthorizationModel:"+storeID+"/"+modelID, func() (interface{}, error) {
		return c.ReadAuthorizationModel(ctx, storeID, modelID)
	})
	if err != nil {
		return nil, err
	}
	return v.(*openfgav1.AuthorizationModel), nil
}

// WriteAuthorizationModel writes the model and drops the store's cached latest model ID.
func (c *cachedOpenFGADatastore) WriteAuthorizationModel(ctx context.Context, storeID string, model *openfgav1.AuthorizationModel) error {
	err := c.OpenFGADatastore.WriteAuthorizationModel(ctx, storeID, model)

	if c.latestModelIDCache != nil {
		// Invalidate even on error: a write can commit and still return one (e.g. timeout after commit).
		c.mu.Lock()
		c.gen++
		c.latestModelIDCache.Delete(LatestModelIDCacheKey(storeID))
		c.mu.Unlock()
		// Callers arriving after the write must not join a lookup that started before it.
		c.lookupGroup.Forget("FindLatestAuthorizationModel:" + storeID)
	}
	return err
}

// Close closes the datastore and cleans up any residual resources.
func (c *cachedOpenFGADatastore) Close() {
	c.cache.Stop()
	if c.latestModelIDCache != nil {
		c.latestModelIDCache.Stop()
	}
	c.OpenFGADatastore.Close()
}
