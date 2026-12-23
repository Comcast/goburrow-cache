# goburrow-cache

Comcast's fork of [goburrow/cache](https://github.com/goburrow/cache) (`v0.1.3`), providing partial implementations of [Guava Cache](https://github.com/google/guava) in Go with a generic typed API, hot-path optimizations, and concurrency/invalidation fixes. Licensed under [BSD-3-Clause](LICENSE).

Supported cache replacement policies:

- **LRU** (`"lru"`)
- **Segmented LRU** (`"slru"`, default)
- **TinyLFU** (`"tinylfu"`, experimental — inspired by [Caffeine](https://github.com/ben-manes/caffeine) and [go-tinylfu](https://github.com/dgryski/go-tinylfu))

## Install & Requirements

```bash
go get [github.com/Comcast/goburrow-cache](https://github.com/Comcast/goburrow-cache)
```

- **Go:** `1.26.10`
- **Direct dependencies:** `github.com/zeebo/xxh3 v1.2.1`, `golang.org/x/sync v0.25.0`

## Key Differences from Upstream `goburrow/cache` (`v0.1.3`)

### Generic API (`typed_cache.go`)

- Adds `TypedCache[K comparable, V any]` (`NewTypedCache`) and `TypedLoadingCache[K comparable, V any]` (`NewTypedLoadingCache`) alongside the existing untyped `Cache` and `LoadingCache` interfaces with zero breaking changes.
- Reuses all existing `With...` options and shares the same underlying `localCache` engine and fixes.
- `GetAllKeys()`, `GetAllValues()`, and `GetAll()` return early when the cache is empty and use `cache.walk` to collect entries directly into the typed slice or map, avoiding intermediate `[]interface{}` / `map[interface{}]interface{}` allocations.

### Added API Methods

- `GetAllKeys()`, `GetAllValues()`, `GetAll()`, and `Size()` on `Cache` (skipping invalidated entries).
- `RefreshIfModifiedAfter(Key, int64)` on `LoadingCache` (and `TypedLoadingCache`), taking `modifiedTime` in Unix nanoseconds with unconditional `writeTime` recording on writes/loads when a loader, `expireAfterWrite`, or `refreshAfterWrite` is configured.

### Hot-Path Performance

- **Hashing:** `xxh3.HashString` replaces FNV-1a byte-loop string hashing; numeric/pointer keys use a splitmix64 finalizer instead of FNV-1a; `sum()` matches builtin `string` and numeric types before checking the `Hash` interface.
- **Sharding & cache-line padding:** 16 cache-line-padded `sync.Map` shards (up from 4), plus cache-line padding on `cache.size`, `statsCounter` hit/miss counters, `readCount`, and `closing` (`atomic.Bool`).
- **Event batching & expiry:** `events` channel buffer increased from 64 to 1024 with non-blocking batches up to 256 events; `nowNanoIfNeeded` skips clock reads when timestamps are unused; `expireEntries()` bounds scans with `expireScanMax` (`8 * drainMax`).

### Concurrency & Loading Safety

- **Singleflight deduplication:** `singleflight.Group` coalesces concurrent loads per key, with a dedicated zero-allocation `loadGroupString` for string keys so they can never collide with encoded non-string keys.
- **Coalesced insert safety:** `loadResult` uses an atomic `claimed` flag so exactly one waiter inserts and records load success, without overwriting a racing `Put`.
- **Invalidation safety:** `cache.getOrSet` replaces invalidated entries via `CompareAndSwap`, `cache.delete` uses `CompareAndDelete`, and `Put`, `Get`, `Refresh`, `RefreshIfModifiedAfter`, `refreshAsync`, and `write` guard on `getInvalidated()` so invalidated entries are never served, written into, refreshed, or re-admitted.
- **TinyLFU / SLRU fixes:** Overflowing TinyLFU candidates remain in the map during `slru.admit` (closing an `Invalidate` gap) and are dropped if invalidated or rejected; `slruCache.markAccess` checks `probationCap > 0` so bounded caches with `maximumSize = 1` demote properly.
- **Invalidate edge case:** When the cache is at its maximum size, a key added just before `Invalidate` may not be stored yet; it is then not invalidated and may appear in the cache afterwards.

### Nil Values

Nil values are never stored, following Guava. Upstream panicked (`sync/atomic: store of nil value into Value`), including inside background refresh goroutines, which crashed the process.

- `Put(k, nil)` behaves like `Invalidate(k)`, since `Put` cannot return an error.
- A loader returning `(nil, nil)` makes `Get` return `cache.ErrNilValue`; nothing is cached and a load error is recorded.
- A refresh (loader or `Reloader`) producing `(nil, nil)` keeps the previous value and records a load error.
- For the typed API this applies only to nil interface values (when `V` is an interface type such as `error` or `any`); typed nil pointers, slices, and maps are stored normally.
- A key must still always hold values of the same concrete type: `Put(k, 1)` followed by `Put(k, "x")` panics. For the typed API this can only happen when `V` is an interface type.

## Usage Example

```go
package main

import (
	"fmt"
	"time"

	"[github.com/Comcast/goburrow-cache](https://github.com/Comcast/goburrow-cache)"
)

type User struct {
	ID   string
	Name string
}

func main() {
	c := cache.NewTypedCache[string, *User](
		cache.WithMaximumSize(100),
		cache.WithExpireAfterWrite(5*time.Minute),
	)
	defer c.Close()

	c.Put("u1", &User{ID: "u1", Name: "Alice"})
	if u, ok := c.GetIfPresent("u1"); ok {
		fmt.Println(u.ID, u.Name)
	}

	users := c.GetAllValues()
	fmt.Printf("cached users: %d\n", len(users))
}
```

For automatic load-on-miss caching with `singleflight` coalescing and `RefreshIfModifiedAfter`, use `cache.NewTypedLoadingCache(loader, opts...)`; see `ExampleNewTypedLoadingCache` in [typed_cache_example_test.go](typed_cache_example_test.go). The original untyped constructors `cache.New(opts...)` and `cache.NewLoadingCache(loader, opts...)` remain unchanged.

## Performance & Traces

See [traces](traces/) for workload replay harnesses and the upstream [benchmark wiki](https://github.com/goburrow/cache/wiki/Benchmark).

[traces/report.png]
