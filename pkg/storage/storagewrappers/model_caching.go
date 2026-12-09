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

type cachedOpenFGADatastore struct {
	storage.OpenFGADatastore
	lookupGroup singleflight.Group
	cache       storage.InMemoryCache[*cachedAuthorizationModel]

	latestModelTTL time.Duration

	// genMu makes a lookup's generation check and cache Sets atomic with a write's invalidation.
	genMu sync.Mutex
	// gens holds a store only while a lookup for it is in flight, so unknown store IDs cannot grow it without bound.
	gens map[string]*storeGen
}

// storeGen counts writes to a store; refs is the number of in-flight lookups relying on it.
type storeGen struct {
	gen  uint64
	refs int
}

// beginLookup registers an in-flight lookup and returns the store's generation to compare against after it.
func (c *cachedOpenFGADatastore) beginLookup(storeID string) (*storeGen, uint64) {
	c.genMu.Lock()
	defer c.genMu.Unlock()

	sg, ok := c.gens[storeID]
	if !ok {
		sg = &storeGen{}
		c.gens[storeID] = sg
	}
	sg.refs++
	return sg, sg.gen
}

func (c *cachedOpenFGADatastore) endLookup(storeID string, sg *storeGen) {
	c.genMu.Lock()
	defer c.genMu.Unlock()

	sg.refs--
	if sg.refs == 0 {
		delete(c.gens, storeID)
	}
}

// CachedOpenFGADatastoreOption configures [NewCachedOpenFGADatastore].
type CachedOpenFGADatastoreOption func(*cachedOpenFGADatastore)

// WithLatestModelTTL remembers each store's latest authorization model for ttl, so
// FindLatestAuthorizationModel avoids a datastore round trip while the entry is fresh.
// A ttl <= 0 disables it. WriteAuthorizationModel invalidates the entry on this node only:
// other nodes may return the previous latest model for up to ttl after a write, plus the duration
// of any lookup already in flight, since its ttl starts when it fills the cache. A lookup served by
// a lagging read replica can re-cache the previous model for a full ttl, so staleness can last up
// to the replica lag plus ttl.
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
		gens:             make(map[string]*storeGen),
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
		return cachedEntry.AuthorizationModel, nil
	}

	model, err := c.OpenFGADatastore.ReadAuthorizationModel(ctx, storeID, modelID)
	if err != nil {
		return nil, err
	}

	c.cache.Set(cacheKey, &cachedAuthorizationModel{model}, ttl) // These are immutable, once created, there cannot be edits, therefore they can be cached without ttl.

	return model, nil
}

// cachedLatestModel returns the store's remembered latest model, if any.
func (c *cachedOpenFGADatastore) cachedLatestModel(storeID string) (*openfgav1.AuthorizationModel, bool) {
	entry := c.cache.Get(LatestModelCacheKey(storeID))
	if entry == nil {
		return nil, false
	}
	return entry.AuthorizationModel, true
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

		sg, gen := c.beginLookup(storeID)
		defer c.endLookup(storeID, sg)

		model, err := c.OpenFGADatastore.FindLatestAuthorizationModel(ctx, storeID)
		if err != nil {
			// Not cached, including ErrNotFound: a model may be written right after and must be seen at once.
			return nil, err
		}

		// A write that landed during the lookup bumped gen; caching this result would resurrect the previous model.
		// Zero-type models are skipped because ReadAuthorizationModel must return ErrNotFound for them.
		c.genMu.Lock()
		if sg.gen == gen && len(model.GetTypeDefinitions()) > 0 {
			entry := &cachedAuthorizationModel{model}
			c.cache.Set(LatestModelCacheKey(storeID), entry, c.latestModelTTL)
			c.cache.Set(ModelCacheKey(storeID, model.GetId()), entry, ttl)
		}
		c.genMu.Unlock()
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
		c.genMu.Lock()
		if sg, ok := c.gens[storeID]; ok {
			sg.gen++
		}
		c.cache.Delete(LatestModelCacheKey(storeID))
		c.genMu.Unlock()
		// Callers arriving after the write must not join a lookup that started before it.
		c.lookupGroup.Forget("FindLatestAuthorizationModel:" + storeID)
	}
	return err
}

// Close closes the datastore and cleans up any residual resources.
func (c *cachedOpenFGADatastore) Close() {
	c.cache.Stop()
	c.OpenFGADatastore.Close()
}
