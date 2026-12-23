package cache

import (
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
)

const (
	// Default maximum number of cache entries.
	maximumCapacity = 1 << 30
	// Buffer size of entry channels
	chanBufSize = 1024
	// Maximum number of entries to be drained in a single clean up.
	drainMax = 16
	// Maximum number of entries scanned in a single clean up, including
	// entries that turn out not to need removal or refresh. Bounds the
	// refresh scan, which otherwise walks every already-loading entry.
	expireScanMax = 8 * drainMax
	// Maximum number of events processed as one batch by processEntries.
	eventBatchMax = 256
	// Number of cache access operations that will trigger clean up.
	drainThreshold = 64
)

// currentTime is an alias for time.Now, used for testing.
var currentTime = time.Now

// localCache is an asynchronous LRU cache.
type localCache struct {
	// internal data structure
	cache cache // Must be aligned on 32-bit

	// user configurations
	expireAfterAccess time.Duration
	expireAfterWrite  time.Duration
	refreshAfterWrite time.Duration
	policyName        string

	onInsertion Func
	onRemoval   Func

	loader   LoaderFunc
	reloader Reloader
	stats    StatsCounter

	// Precomputed at init from the configuration above, so hot paths can
	// skip clock reads and expiry work that cannot have any effect.
	// needAccessTime: entry access times are maintained (expireAfterAccess).
	// needWriteTime: entry write times are maintained (expireAfterWrite,
	// refreshAfterWrite, or a loader, for RefreshIfModifiedAfter).
	// expiryEnabled: expireEntries has anything to do.
	needAccessTime bool
	needWriteTime  bool
	expiryEnabled  bool

	// cap is the cache capacity.
	cap int

	// accessQueue is the cache retention policy, which manages entries by access time.
	accessQueue policy
	// writeQueue is for managing entries by write time.
	// It is only fulfilled when expireAfterWrite or refreshAfterWrite is set.
	writeQueue policy
	// events is the cache event queue for processEntries
	events chan entryEvent

	// loadGroup deduplicates concurrent loads for the same non-string key.
	// loadGroupString does the same for string keys. Keeping them separate
	// means a string key can never collide with the encoded form of a
	// non-string key (e.g. "int:1" vs int(1)), while string keys still
	// need no encoding or allocation.
	loadGroup       singleflight.Group
	loadGroupString singleflight.Group

	// readCount is a counter of the number of reads since the last write.
	// It is only touched by the processEntries goroutine, so it needs no
	// atomic access. It is padded onto its own cache line so the consumer
	// writing it does not bounce the line senders read closing from.
	readCount int
	_         [56]byte

	// for closing routines created by this cache.
	// closing is read by every event sender; keep it on its own cache line.
	closing atomic.Bool
	_       [60]byte
	closeWG sync.WaitGroup
}

// newLocalCache returns a default localCache.
// init must be called before this cache can be used.
func newLocalCache() *localCache {
	return &localCache{
		cap:   maximumCapacity,
		cache: cache{},
		stats: &statsCounter{},
	}
}

// init initializes cache replacement policy after all user configuration properties are set.
func (c *localCache) init() {
	c.needAccessTime = c.expireAfterAccess > 0
	c.needWriteTime = c.expireAfterWrite > 0 || c.refreshAfterWrite > 0 || c.loader != nil
	c.expiryEnabled = c.expireAfterAccess > 0 || c.expireAfterWrite > 0 ||
		(c.loader != nil && c.refreshAfterWrite > 0)
	c.accessQueue = newPolicy(c.policyName)
	c.accessQueue.init(&c.cache, c.cap)
	if c.expireAfterWrite > 0 || c.refreshAfterWrite > 0 {
		c.writeQueue = &recencyQueue{}
	} else {
		c.writeQueue = discardingQueue{}
	}
	c.writeQueue.init(&c.cache, c.cap)
	c.events = make(chan entryEvent, chanBufSize)

	c.closeWG.Add(1)
	go c.processEntries()
}

// Close implements io.Closer and always returns a nil error.
// Caller would ensure the cache is not being used (reading and writing) before closing.
func (c *localCache) Close() error {
	if c.closing.CompareAndSwap(false, true) {
		// Do not close events channel to avoid panic when cache is still being used.
		c.events <- entryEvent{nil, eventClose}
		// Wait for the goroutine to close this channel
		c.closeWG.Wait()
	}
	return nil
}

// GetIfPresent gets cached value from entries list and updates
// last access time for the entry if it is found.
func (c *localCache) GetIfPresent(k Key) (Value, bool) {
	en := c.cache.get(k, sum(k))
	if en == nil {
		c.stats.RecordMisses(1)
		return nil, false
	}
	now := c.nowNanoIfNeeded(c.needAccessTime || c.expireAfterWrite > 0)
	if c.isExpired(en, now) {
		c.sendEvent(eventDelete, en)
		c.stats.RecordMisses(1)
		return nil, false
	}
	c.setEntryAccessTime(en, now)
	c.sendEvent(eventAccess, en)
	c.stats.RecordHits(1)
	return en.getValue(), true
}

// Put adds new entry to entries list. A nil v invalidates k instead, as nil
// values are never stored.
func (c *localCache) Put(k Key, v Value) {
	if v == nil {
		c.Invalidate(k)
		return
	}
	h := sum(k)
	en := c.cache.get(k, h)
	now := c.nowNanoIfNeeded(c.needWriteTime || c.needAccessTime)
	if en == nil || en.getInvalidated() {
		// New key, or the entry was invalidated and is awaiting removal:
		// never write into an invalidated entry, add a new one instead.
		replacing := en != nil
		en = newEntry(k, v, h)
		c.setEntryWriteTime(en, now)
		c.setEntryAccessTime(en, now)
		// Add to the cache directly so the new value is available immediately.
		// However, only do this within the cache capacity (approximately).
		// Replacing an invalidated entry does not grow the cache.
		if replacing || c.cap == 0 || c.cache.len() < c.cap {
			cen := c.cache.getOrSet(en)
			if cen != nil {
				cen.setValue(v)
				c.setEntryWriteTime(cen, now)
				en = cen
			}
		}
	} else {
		// Update value and send notice
		en.setValue(v)
		c.setEntryWriteTime(en, now)
	}
	c.sendEvent(eventWrite, en)
}

// Invalidate removes the entry associated with key k.
func (c *localCache) Invalidate(k Key) {
	en := c.cache.get(k, sum(k))
	if en != nil {
		en.setInvalidated(true)
		c.sendEvent(eventDelete, en)
	}
}

// InvalidateAll resets entries list.
func (c *localCache) InvalidateAll() {
	c.cache.walk(func(en *entry) {
		en.setInvalidated(true)
	})
	c.sendEvent(eventDelete, nil)
}

// Get returns value associated with k or call underlying loader to retrieve value
// if it is not in the cache. The returned value is only cached when loader returns
// nil error.
func (c *localCache) Get(k Key) (Value, error) {
	h := sum(k)
	en := c.cache.get(k, h)
	if en == nil || en.getInvalidated() {
		// An invalidated entry is awaiting removal; never serve its value.
		c.stats.RecordMisses(1)
		return c.load(k, h)
	}
	// Check if this entry needs to be refreshed
	now := c.nowNanoIfNeeded(c.needAccessTime || c.expireAfterWrite > 0)
	if c.isExpired(en, now) {
		if c.loader == nil {
			c.sendEvent(eventDelete, en)
		} else {
			// For loading cache, we do not delete entry but leave it to
			// the eviction policy, so users still can get the old value.
			c.setEntryAccessTime(en, now)
			c.refreshAsync(en)
		}
		c.stats.RecordMisses(1)
	} else {
		c.setEntryAccessTime(en, now)
		c.sendEvent(eventAccess, en)
		c.stats.RecordHits(1)
	}
	return en.getValue(), nil
}

// GetAllKeys returns all keys.
func (c *localCache) GetAllKeys() []interface{} {
	keys := make([]interface{}, 0, c.cache.len())
	c.cache.walk(func(en *entry) {
		if !en.getInvalidated() {
			keys = append(keys, en.key)
		}
	})
	return keys
}

// GetAllValues returns all values.
func (c *localCache) GetAllValues() []interface{} {
	values := make([]interface{}, 0, c.cache.len())
	c.cache.walk(func(en *entry) {
		if !en.getInvalidated() {
			values = append(values, en.getValue())
		}
	})
	return values
}

// GetAll returns all entries.
func (c *localCache) GetAll() map[interface{}]interface{} {
	var values = make(map[interface{}]interface{}, c.cache.len())
	c.cache.walk(func(en *entry) {
		if !en.getInvalidated() {
			values[en.key] = en.getValue()
		}
	})
	return values
}

// Size returns the number of entries in the cache.
func (c *localCache) Size() int {
	return c.cache.len()
}

// Refresh asynchronously reloads value for Key if it existed, otherwise
// it will synchronously load and block until it value is loaded.
func (c *localCache) Refresh(k Key) {
	if c.loader == nil {
		return
	}
	h := sum(k)
	en := c.cache.get(k, h)
	if en == nil || en.getInvalidated() {
		c.load(k, h)
	} else {
		c.refreshAsync(en)
	}
}

// RefreshIfModifiedAfter asynchronously reloads value for Key if the provided modifiedTime
// (in Unix nanoseconds) is greater than the entry's last write time. If the entry doesn't exist,
// it will synchronously load and block until the value is loaded.
func (c *localCache) RefreshIfModifiedAfter(k Key, modifiedTime int64) {
	if c.loader == nil {
		return
	}
	h := sum(k)
	en := c.cache.get(k, h)
	if en == nil || en.getInvalidated() {
		c.load(k, h)
	} else {
		// Only refresh if the data was modified after the entry was last loaded
		if modifiedTime > en.getWriteTime() {
			c.refreshAsync(en)
		}
	}
}

// Stats copies cache stats to t.
func (c *localCache) Stats(t *Stats) {
	c.stats.Snapshot(t)
}

// processEntries consumes cache events on a single goroutine. Events are
// processed in the order they were sent; after the first event of a batch,
// any already-queued events are drained without blocking (up to
// eventBatchMax) and expiry cleanup runs once for the whole batch instead
// of after every event. Cleanup therefore happens slightly later than it
// used to relative to later events in the same batch, but no event is
// reordered, dropped, or processed after a close event.
func (c *localCache) processEntries() {
	defer c.closeWG.Done()
	for {
		e, ok := <-c.events
		if !ok {
			return
		}
		// Cleanup bookkeeping for this batch, mirroring the old per-event
		// postWriteCleanup/postReadCleanup calls.
		sawWrite := false
		readEvents := 0
		flushCleanup := func() {
			if sawWrite {
				c.readCount = 0
				c.expireEntries()
			} else if readEvents > 0 {
				c.readCount += readEvents
				if c.readCount > drainThreshold {
					c.readCount = 0
					c.expireEntries()
				}
			}
			sawWrite = false
			readEvents = 0
		}
		for batch := 0; ; batch++ {
			switch e.event {
			case eventWrite:
				c.write(e.entry)
				sawWrite = true
			case eventAccess:
				c.access(e.entry)
				readEvents++
			case eventDelete:
				if e.entry == nil {
					c.removeAll()
				} else {
					c.remove(e.entry)
				}
				readEvents++
			case eventClose:
				// Preserve the old behavior of running cleanup for the
				// events before the close before tearing down.
				flushCleanup()
				if c.reloader != nil {
					// Stop all refresh tasks.
					c.reloader.Close()
				}
				c.removeAll()
				return
			}
			if batch >= eventBatchMax-1 {
				break
			}
			select {
			case e = <-c.events:
			default:
				goto batchDone
			}
		}
	batchDone:
		flushCleanup()
	}
}

// sendEvent sends event only when the cache is not closing/closed.
func (c *localCache) sendEvent(typ event, en *entry) {
	if !c.closing.Load() {
		c.events <- entryEvent{en, typ}
	}
}

// This function must only be called from processEntries goroutine.
func (c *localCache) write(en *entry) {
	if en.getInvalidated() {
		// en was invalidated before this write was processed: never
		// (re)admit it. Finish removing it instead, including from the map
		// when no policy list holds it yet (its delete event may already
		// have been processed as a no-op), so it cannot linger there.
		c.remove(en)
		if c.cache.delete(en) && c.onRemoval != nil {
			c.onRemoval(en.key, en.getValue())
		}
		return
	}
	ren := c.accessQueue.write(en)
	c.writeQueue.write(en)
	if c.onInsertion != nil {
		c.onInsertion(en.key, en.getValue())
	}
	if ren != nil {
		c.writeQueue.remove(ren)
		// An entry has been evicted
		c.stats.RecordEviction()
		if c.onRemoval != nil {
			c.onRemoval(ren.key, ren.getValue())
		}
	}
}

// removeAll remove all entries in the cache.
// This function must only be called from processEntries goroutine.
func (c *localCache) removeAll() {
	c.accessQueue.iterate(func(en *entry) bool {
		c.remove(en)
		return true
	})
}

// remove removes the given element from the cache and entries list.
// It also calls onRemoval callback if it is set.
func (c *localCache) remove(en *entry) {
	ren := c.accessQueue.remove(en)
	c.writeQueue.remove(en)
	if ren != nil && c.onRemoval != nil {
		c.onRemoval(ren.key, ren.getValue())
	}
}

// access moves the given element to the top of the entries list.
// This function must only be called from processEntries goroutine.
func (c *localCache) access(en *entry) {
	c.accessQueue.access(en)
}

// loadResult wraps a loaded value so coalesced callers can claim the
// insert and load-success record exactly once (see load).
type loadResult struct {
	value   Value
	claimed int32 // atomic
}

// load uses current loader to synchronously retrieve value for k and adds new
// entry to the cache only if loader returns a nil error.
// h is the pre-computed hash of k from the caller, passed to avoid recomputing it.
func (c *localCache) load(k Key, h uint64) (Value, error) {
	if c.loader == nil {
		panic("cache loader function must be set")
	}
	start := currentTime()
	// Coalesce concurrent loads for the same key to avoid thundering herd.
	// The result wrapper lets exactly one of the coalesced callers claim
	// the insert and the load-success record; checking the cache instead
	// races, because several waiters can observe "not inserted yet"
	// before any of them inserts.
	group, groupKey := c.singleflightGroup(k)
	result, err, shared := group.Do(groupKey, func() (interface{}, error) {
		v, err := c.loader(k)
		if err != nil {
			return nil, err
		}
		if v == nil {
			return nil, ErrNilValue
		}
		return &loadResult{value: v}, nil
	})
	now := currentTime()
	loadTime := now.Sub(start)
	if err != nil {
		c.stats.RecordLoadError(loadTime)
		return nil, err
	}
	res := result.(*loadResult)
	v := res.value
	if !atomic.CompareAndSwapInt32(&res.claimed, 0, 1) {
		// Another caller sharing this load is inserting the value and
		// recording the load success.
		return v, nil
	}
	nowNano := now.UnixNano()
	en := newEntry(k, v, h)
	c.setEntryWriteTime(en, nowNano)
	c.setEntryAccessTime(en, nowNano)
	if c.cap == 0 || c.cache.len() < c.cap {
		cen := c.cache.getOrSet(en)
		if cen != nil {
			if shared {
				// An entry appeared while the load was in flight (for
				// example a racing Put). Do not overwrite it; the load
				// still counts once, here.
				c.stats.RecordLoadSuccess(loadTime)
				return v, nil
			}
			cen.setValue(v)
			c.setEntryWriteTime(cen, nowNano)
			en = cen
		}
	}
	c.sendEvent(eventWrite, en)
	c.stats.RecordLoadSuccess(loadTime)
	return v, nil
}

// refreshAsync reloads value in a go routine or using custom executor if defined.
func (c *localCache) refreshAsync(en *entry) bool {
	if en.getLoading() || en.getInvalidated() {
		return false
	}
	if en.setLoading(true) {
		// Only do refresh if it isn't running.
		if c.reloader == nil {
			go c.refresh(en)
		} else {
			c.reload(en)
		}
		return true
	}
	return false
}

// refresh reloads value for the given key. If loader returns an error or a
// nil value, the old value is kept. Otherwise, the entry value will be updated.
// This function would only be called by refreshAsync.
func (c *localCache) refresh(en *entry) {
	defer en.setLoading(false)

	start := currentTime()
	v, err := c.loader(en.key)
	if err == nil && v == nil {
		err = ErrNilValue
	}
	now := currentTime()
	loadTime := now.Sub(start)
	if err == nil {
		en.setValue(v)
		c.setEntryWriteTime(en, now.UnixNano())
		c.sendEvent(eventWrite, en)
		c.stats.RecordLoadSuccess(loadTime)
	} else {
		// TODO: Log error
		c.stats.RecordLoadError(loadTime)
	}
}

// reload uses user-defined reloader to reloads value.
func (c *localCache) reload(en *entry) {
	start := currentTime()
	setFn := func(newValue Value, err error) {
		defer en.setLoading(false)
		now := currentTime()
		loadTime := now.Sub(start)
		if err == nil && newValue == nil {
			err = ErrNilValue
		}
		if err == nil {
			en.setValue(newValue)
			c.setEntryWriteTime(en, now.UnixNano())
			c.sendEvent(eventWrite, en)
			c.stats.RecordLoadSuccess(loadTime)
		} else {
			c.stats.RecordLoadError(loadTime)
		}
	}
	c.reloader.Reload(en.key, en.getValue(), setFn)
}

// expireEntries removes expired entries and starts due refreshes.
// This function must only be called from processEntries goroutine.
func (c *localCache) expireEntries() {
	if !c.expiryEnabled {
		return
	}
	remain := drainMax
	scanned := 0
	now := currentTime().UnixNano()
	if c.expireAfterAccess > 0 {
		expiry := now - int64(c.expireAfterAccess)
		c.accessQueue.iterate(func(en *entry) bool {
			scanned++
			if remain == 0 || scanned > expireScanMax || en.getAccessTime() >= expiry {
				// Can stop as the entries are sorted by access time.
				// (the next entry is accessed more recently.)
				return false
			}
			// accessTime + expiry passed
			c.remove(en)
			c.stats.RecordEviction()
			remain--
			return remain > 0
		})
	}
	if remain > 0 && c.expireAfterWrite > 0 {
		expiry := now - int64(c.expireAfterWrite)
		c.writeQueue.iterate(func(en *entry) bool {
			scanned++
			if remain == 0 || scanned > expireScanMax || en.getWriteTime() >= expiry {
				return false
			}
			// writeTime + expiry passed
			c.remove(en)
			c.stats.RecordEviction()
			remain--
			return remain > 0
		})
	}
	if remain > 0 && c.loader != nil && c.refreshAfterWrite > 0 {
		expiry := now - int64(c.refreshAfterWrite)
		c.writeQueue.iterate(func(en *entry) bool {
			scanned++
			if remain == 0 || scanned > expireScanMax || en.getWriteTime() >= expiry {
				return false
			}
			// FIXME: This can cause deadlock if the custom executor runs refresh in current go routine.
			// The refresh function, when finish, will send to event channels.
			if c.refreshAsync(en) {
				// TODO: Maybe move this entry up?
				remain--
			}
			return remain > 0
		})
	}
}

// nowNanoIfNeeded returns the current time in Unix nanoseconds, or 0 without
// reading the clock when the caller does not need a timestamp.
func (c *localCache) nowNanoIfNeeded(needed bool) int64 {
	if !needed {
		return 0
	}
	return currentTime().UnixNano()
}

// isExpired reports whether en is invalidated or past its expiry. now is
// in Unix nanoseconds and is only consulted when an expiry is configured;
// callers pass 0 when neither expiry applies.
func (c *localCache) isExpired(en *entry, now int64) bool {
	if en.getInvalidated() {
		return true
	}
	if c.expireAfterAccess > 0 && en.getAccessTime() < now-int64(c.expireAfterAccess) {
		// accessTime + expiry passed
		return true
	}
	if c.expireAfterWrite > 0 && en.getWriteTime() < now-int64(c.expireAfterWrite) {
		// writeTime + expiry passed
		return true
	}
	return false
}

// setEntryAccessTime sets access time if needed. now is in Unix nanoseconds.
func (c *localCache) setEntryAccessTime(en *entry, now int64) {
	if c.needAccessTime {
		en.setAccessTime(now)
	}
}

// setEntryWriteTime sets write time if needed. now is in Unix nanoseconds.
func (c *localCache) setEntryWriteTime(en *entry, now int64) {
	if c.needWriteTime {
		en.setWriteTime(now)
	}
}

// New returns a local in-memory Cache.
func New(options ...Option) Cache {
	c := newLocalCache()
	for _, opt := range options {
		opt(c)
	}
	c.init()
	return c
}

// NewLoadingCache returns a new LoadingCache with given loader function
// and cache options.
func NewLoadingCache(loader LoaderFunc, options ...Option) LoadingCache {
	c := newLocalCache()
	c.loader = loader
	for _, opt := range options {
		opt(c)
	}
	c.init()
	return c
}

// Option add options for default Cache.
type Option func(c *localCache)

// WithMaximumSize returns an Option which sets maximum size for the cache.
// Any non-positive numbers is considered as unlimited.
func WithMaximumSize(size int) Option {
	if size < 0 {
		size = 0
	}
	if size > maximumCapacity {
		size = maximumCapacity
	}
	return func(c *localCache) {
		c.cap = size
	}
}

// WithRemovalListener returns an Option to set cache to call onRemoval for each
// entry evicted from the cache.
func WithRemovalListener(onRemoval Func) Option {
	return func(c *localCache) {
		c.onRemoval = onRemoval
	}
}

// WithExpireAfterAccess returns an option to expire a cache entry after the
// given duration without being accessed.
func WithExpireAfterAccess(d time.Duration) Option {
	return func(c *localCache) {
		c.expireAfterAccess = d
	}
}

// WithExpireAfterWrite returns an option to expire a cache entry after the
// given duration from creation.
func WithExpireAfterWrite(d time.Duration) Option {
	return func(c *localCache) {
		c.expireAfterWrite = d
	}
}

// WithRefreshAfterWrite returns an option to refresh a cache entry after the
// given duration. This option is only applicable for LoadingCache.
func WithRefreshAfterWrite(d time.Duration) Option {
	return func(c *localCache) {
		c.refreshAfterWrite = d
	}
}

// WithStatsCounter returns an option which overrides default cache stats counter.
func WithStatsCounter(st StatsCounter) Option {
	return func(c *localCache) {
		c.stats = st
	}
}

// WithPolicy returns an option which sets cache policy associated to the given name.
// Supported policies are: lru, slru, tinylfu.
func WithPolicy(name string) Option {
	return func(c *localCache) {
		c.policyName = name
	}
}

// WithReloader returns an option which sets reloader for a loading cache.
// By default, each asynchronous reload is run in a go routine.
// This option is only applicable for LoadingCache.
func WithReloader(reloader Reloader) Option {
	return func(c *localCache) {
		c.reloader = reloader
	}
}

// withInsertionListener is used for testing.
func withInsertionListener(onInsertion Func) Option {
	return func(c *localCache) {
		c.onInsertion = onInsertion
	}
}

// singleflightGroup returns the singleflight group and key used to
// coalesce concurrent loads for k. String keys use their own group with
// the key itself (0 heap allocations), so they can never collide with the
// encoded form of a non-string key.
func (c *localCache) singleflightGroup(k Key) (*singleflight.Group, string) {
	if s, ok := k.(string); ok {
		return &c.loadGroupString, s
	}
	return &c.loadGroup, singleflightKey(k)
}

// singleflightKey encodes a non-string key for load coalescing. The type
// prefix keeps distinct key types with equal values (e.g. int(1) and
// int64(1)) from coalescing into one load.
func singleflightKey(k Key) string {
	switch v := k.(type) {
	case int:
		return "int:" + strconv.FormatInt(int64(v), 10)
	case int8:
		return "int8:" + strconv.FormatInt(int64(v), 10)
	case int16:
		return "int16:" + strconv.FormatInt(int64(v), 10)
	case int32:
		return "int32:" + strconv.FormatInt(int64(v), 10)
	case int64:
		return "int64:" + strconv.FormatInt(v, 10)
	case uint:
		return "uint:" + strconv.FormatUint(uint64(v), 10)
	case uint8:
		return "uint8:" + strconv.FormatUint(uint64(v), 10)
	case uint16:
		return "uint16:" + strconv.FormatUint(uint64(v), 10)
	case uint32:
		return "uint32:" + strconv.FormatUint(uint64(v), 10)
	case uint64:
		return "uint64:" + strconv.FormatUint(v, 10)
	}
	// Fallback: any other key type. Note string keys never reach here;
	// they are coalesced in a separate group (see singleflightGroup).
	return fmt.Sprintf("%T:%v", k, k)
}
