package cache

import "fmt"

// TypedCache is a generic key-value cache whose entries remain cached until
// evicted or manually invalidated. It mirrors Cache with compile-time key and
// value types.
type TypedCache[K comparable, V any] interface {
	// GetIfPresent returns the value associated with k, or the zero value of V
	// and false if there is no cached value for k.
	GetIfPresent(k K) (V, bool)

	// GetAllKeys returns all non-invalidated keys currently in the cache.
	GetAllKeys() []K

	// GetAllValues returns all non-invalidated values currently in the cache.
	GetAllValues() []V

	// GetAll returns a map of all non-invalidated entries currently in the cache.
	GetAll() map[K]V

	// Put associates v with k, replacing any existing value.
	// If v is a nil interface value (possible when V is an interface type),
	// Put behaves like Invalidate(k). Typed nil pointers, maps, slices, etc.
	// are non-nil Values and are stored normally.
	Put(k K, v V)

	// Invalidate discards the cached value of k.
	// When the cache is at its maximum size, a key added just before
	// Invalidate may not be stored yet; it is then not invalidated and
	// may appear in the cache afterwards.
	Invalidate(k K)

	// InvalidateAll discards all entries.
	InvalidateAll()

	// Size returns the number of entries in the cache.
	Size() int

	// Stats copies cache statistics into s.
	Stats(s *Stats)

	// Close implements io.Closer for cleaning up all resources.
	// Callers must ensure the cache is not in use before closing or after close.
	Close() error
}

// TypedLoadingCache is a generic cache that loads missing values automatically
// via a typed loader function. It mirrors LoadingCache with compile-time key
// and value types.
type TypedLoadingCache[K comparable, V any] interface {
	TypedCache[K, V]

	// Get returns the value associated with k, calling the underlying loader
	// if k is not present. If the loader returns a nil interface value with a
	// nil error, Get returns ErrNilValue and nothing is cached.
	Get(k K) (V, error)

	// Refresh loads a new value for k. If k already exists, the previous value
	// continues to be returned by Get while the new value loads asynchronously.
	// If k does not exist, Refresh blocks until the value is loaded.
	Refresh(k K)

	// RefreshIfModifiedAfter asynchronously reloads the value for k if
	// modifiedTime (in Unix nanoseconds) is greater than the entry's last write
	// time. If k does not exist, it loads synchronously and blocks.
	RefreshIfModifiedAfter(k K, modifiedTime int64)
}

type typedCache[K comparable, V any] struct {
	inner *localCache
}

var _ TypedLoadingCache[string, int] = (*typedCache[string, int])(nil)

// NewTypedCache returns a local in-memory TypedCache configured with options.
func NewTypedCache[K comparable, V any](options ...Option) TypedCache[K, V] {
	return newTypedCache[K, V](nil, options)
}

// NewTypedLoadingCache returns a local in-memory TypedLoadingCache using the
// given typed loader function and options.
func NewTypedLoadingCache[K comparable, V any](loader func(K) (V, error), options ...Option) TypedLoadingCache[K, V] {
	var wrapped LoaderFunc
	if loader != nil {
		wrapped = func(k Key) (Value, error) {
			// Only the typed API writes to inner, so k is always a K.
			return loader(k.(K))
		}
	}
	return newTypedCache[K, V](wrapped, options)
}

func newTypedCache[K comparable, V any](loader LoaderFunc, options []Option) *typedCache[K, V] {
	c := newLocalCache()
	c.loader = loader
	for _, opt := range options {
		opt(c)
	}
	c.init()
	return &typedCache[K, V]{inner: c}
}

func (c *typedCache[K, V]) GetIfPresent(k K) (V, bool) {
	v, ok := c.inner.GetIfPresent(k)
	if !ok {
		var zero V
		return zero, false
	}
	return convertValue[V](v)
}

func (c *typedCache[K, V]) GetAllKeys() []K {
	n := c.inner.cache.len()
	if n == 0 {
		return nil
	}
	keys := make([]K, 0, n)
	c.inner.cache.walk(func(en *entry) {
		if !en.getInvalidated() {
			if k, ok := en.key.(K); ok {
				keys = append(keys, k)
			}
		}
	})
	return keys
}

func (c *typedCache[K, V]) GetAllValues() []V {
	n := c.inner.cache.len()
	if n == 0 {
		return nil
	}
	values := make([]V, 0, n)
	c.inner.cache.walk(func(en *entry) {
		if !en.getInvalidated() {
			if v, ok := convertValue[V](en.getValue()); ok {
				values = append(values, v)
			}
		}
	})
	return values
}

func (c *typedCache[K, V]) GetAll() map[K]V {
	n := c.inner.cache.len()
	if n == 0 {
		return make(map[K]V)
	}
	values := make(map[K]V, n)
	c.inner.cache.walk(func(en *entry) {
		if !en.getInvalidated() {
			k, kok := en.key.(K)
			v, vok := convertValue[V](en.getValue())
			if kok && vok {
				values[k] = v
			}
		}
	})
	return values
}

func (c *typedCache[K, V]) Put(k K, v V) {
	c.inner.Put(k, v)
}

func (c *typedCache[K, V]) Invalidate(k K) {
	c.inner.Invalidate(k)
}

func (c *typedCache[K, V]) InvalidateAll() {
	c.inner.InvalidateAll()
}

func (c *typedCache[K, V]) Size() int {
	return c.inner.Size()
}

func (c *typedCache[K, V]) Stats(s *Stats) {
	c.inner.Stats(s)
}

func (c *typedCache[K, V]) Close() error {
	return c.inner.Close()
}

func (c *typedCache[K, V]) Get(k K) (V, error) {
	v, err := c.inner.Get(k)
	if err != nil {
		var zero V
		return zero, err
	}
	tv, ok := convertValue[V](v)
	if !ok {
		return tv, fmt.Errorf("cache: unexpected value type %T", v)
	}
	return tv, nil
}

func (c *typedCache[K, V]) Refresh(k K) {
	c.inner.Refresh(k)
}

func (c *typedCache[K, V]) RefreshIfModifiedAfter(k K, modifiedTime int64) {
	c.inner.RefreshIfModifiedAfter(k, modifiedTime)
}

// convertValue asserts v to V. Stored values are never nil, and a nil v
// fails the assertion for every V, so it is reported as not ok.
func convertValue[V any](v Value) (V, bool) {
	tv, ok := v.(V)
	return tv, ok
}
