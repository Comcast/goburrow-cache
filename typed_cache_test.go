package cache

import (
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type sampleUser struct {
	ID   string
	Name string
}

func withMockClock(t *testing.T, start time.Time) func(time.Duration) {
	t.Helper()
	prev := currentTime
	var mu sync.Mutex
	now := start
	currentTime = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	t.Cleanup(func() {
		currentTime = prev
	})
	return func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}
}

func TestTypedCacheBasicOperations(t *testing.T) {
	c := NewTypedCache[string, int](WithMaximumSize(10))
	defer c.Close()

	if v, ok := c.GetIfPresent("missing"); ok || v != 0 {
		t.Fatalf("expected (0, false) for missing key, got (%v, %v)", v, ok)
	}

	c.Put("a", 1)
	c.Put("b", 2)
	c.Put("c", 3)

	if v, ok := c.GetIfPresent("a"); !ok || v != 1 {
		t.Fatalf("expected (1, true), got (%v, %v)", v, ok)
	}
	if got := c.Size(); got != 3 {
		t.Fatalf("expected size 3, got %d", got)
	}

	// Overwrite existing key.
	c.Put("b", 20)
	if v, ok := c.GetIfPresent("b"); !ok || v != 20 {
		t.Fatalf("expected (20, true) after overwrite, got (%v, %v)", v, ok)
	}

	// Invalidate single key and verify GetIfPresent + GetAll* skip it immediately.
	c.Invalidate("a")
	if v, ok := c.GetIfPresent("a"); ok || v != 0 {
		t.Fatalf("expected (0, false) after invalidate, got (%v, %v)", v, ok)
	}

	keys := c.GetAllKeys()
	sort.Strings(keys)
	if len(keys) != 2 || keys[0] != "b" || keys[1] != "c" {
		t.Fatalf("expected keys [b c], got %v", keys)
	}

	vals := c.GetAllValues()
	sort.Ints(vals)
	if len(vals) != 2 || vals[0] != 3 || vals[1] != 20 {
		t.Fatalf("expected values [3 20], got %v", vals)
	}

	all := c.GetAll()
	if len(all) != 2 || all["b"] != 20 || all["c"] != 3 {
		t.Fatalf("expected map {b:20 c:3}, got %v", all)
	}

	// InvalidateAll marks all entries invalidated immediately.
	c.InvalidateAll()
	if got := len(c.GetAllKeys()); got != 0 {
		t.Fatalf("expected 0 keys after InvalidateAll, got %d", got)
	}
	if got := len(c.GetAllValues()); got != 0 {
		t.Fatalf("expected 0 values after InvalidateAll, got %d", got)
	}
	if got := len(c.GetAll()); got != 0 {
		t.Fatalf("expected 0 entries after InvalidateAll, got %d", got)
	}

	var st Stats
	c.Stats(&st)
	if st.HitCount != 2 {
		t.Fatalf("expected 2 hits, got %d", st.HitCount)
	}
	if st.MissCount != 2 {
		t.Fatalf("expected 2 misses, got %d", st.MissCount)
	}
}

func TestTypedCachePointerValues(t *testing.T) {
	c := NewTypedCache[string, *sampleUser](WithMaximumSize(16))
	defer c.Close()

	u1 := &sampleUser{ID: "u1", Name: "first"}
	c.Put("u1", u1)

	got, ok := c.GetIfPresent("u1")
	if !ok || got != u1 || got.Name != "first" {
		t.Fatalf("expected (%p, true), got (%p, %v)", u1, got, ok)
	}

	// Nil typed pointer is a valid V value.
	c.Put("nil-user", nil)
	gotNil, ok := c.GetIfPresent("nil-user")
	if !ok || gotNil != nil {
		t.Fatalf("expected (nil, true) for typed nil pointer, got (%v, %v)", gotNil, ok)
	}

	// Missing key returns (nil, false).
	if v, ok := c.GetIfPresent("absent"); ok || v != nil {
		t.Fatalf("expected (nil, false), got (%v, %v)", v, ok)
	}

	all := c.GetAll()
	if len(all) != 2 || all["u1"] != u1 || all["nil-user"] != nil {
		t.Fatalf("unexpected GetAll result: %v", all)
	}
}

func TestTypedCacheMismatchedAndUntypedNilSafety(t *testing.T) {
	c := NewTypedCache[string, int](WithMaximumSize(8)).(*typedCache[string, int])
	defer c.Close()

	// Simulate an entry with a mismatched value type inserted directly.
	c.inner.Put("wrong", "not-an-int")

	if v, ok := c.GetIfPresent("wrong"); ok || v != 0 {
		t.Fatalf("expected (0, false) for mismatched type in GetIfPresent, got (%v, %v)", v, ok)
	}
	if v, err := c.Get("wrong"); err == nil || v != 0 {
		t.Fatalf("expected error for mismatched type in Get, got (%v, %v)", v, err)
	}
	if got := len(c.GetAllValues()); got != 0 {
		t.Fatalf("expected mismatched value skipped in GetAllValues, got %d", got)
	}
	if got := len(c.GetAll()); got != 0 {
		t.Fatalf("expected mismatched entry skipped in GetAll, got %d", got)
	}
	if v, ok := convertValue[int](nil); ok || v != 0 {
		t.Fatalf("expected (0, false) for untyped nil, got (%v, %v)", v, ok)
	}
}

func TestTypedCacheExpireAfterWrite(t *testing.T) {
	advance := withMockClock(t, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))

	c := NewTypedCache[string, string](
		WithMaximumSize(10),
		WithExpireAfterWrite(40*time.Millisecond),
	)
	defer c.Close()

	c.Put("k", "v")
	if v, ok := c.GetIfPresent("k"); !ok || v != "v" {
		t.Fatalf("expected (v, true) before expiry, got (%q, %v)", v, ok)
	}

	advance(60 * time.Millisecond)
	if v, ok := c.GetIfPresent("k"); ok || v != "" {
		t.Fatalf("expected (\"\", false) after expiry, got (%q, %v)", v, ok)
	}
}

func TestTypedLoadingCacheGetAndError(t *testing.T) {
	wantErr := errors.New("load failed")
	var calls int32

	c := NewTypedLoadingCache(func(k string) (*sampleUser, error) {
		atomic.AddInt32(&calls, 1)
		if k == "err" {
			return nil, wantErr
		}
		return &sampleUser{ID: k, Name: "loaded-" + k}, nil
	}, WithMaximumSize(10))
	defer c.Close()

	v, err := c.Get("alpha")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if v == nil || v.ID != "alpha" || v.Name != "loaded-alpha" {
		t.Fatalf("unexpected loaded value: %+v", v)
	}

	// Second call should hit cache.
	v2, err := c.Get("alpha")
	if err != nil || v2 != v {
		t.Fatalf("expected cached pointer %p, got %p (err=%v)", v, v2, err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("expected 1 loader call, got %d", got)
	}

	// Loader error should not be cached.
	if ev, err := c.Get("err"); !errors.Is(err, wantErr) || ev != nil {
		t.Fatalf("expected (nil, wantErr), got (%v, %v)", ev, err)
	}

	var st Stats
	c.Stats(&st)
	if st.LoadSuccessCount != 1 || st.LoadErrorCount != 1 || st.HitCount != 1 || st.MissCount != 2 {
		t.Fatalf("unexpected stats: %s", st.String())
	}
}

func TestTypedLoadingCacheSingleflight(t *testing.T) {
	const workers = 16
	var calls int32
	started := make(chan struct{}, 1)
	release := make(chan struct{})

	c := NewTypedLoadingCache(func(k string) (string, error) {
		if atomic.AddInt32(&calls, 1) == 1 {
			started <- struct{}{}
		}
		<-release
		return "val-" + k, nil
	}, WithMaximumSize(10))
	defer c.Close()

	var wg sync.WaitGroup
	results := make([]string, workers)
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = c.Get("shared")
		}(i)
	}

	<-started
	time.Sleep(25 * time.Millisecond)
	close(release)
	wg.Wait()

	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("expected singleflight to coalesce into 1 call, got %d", got)
	}
	for i := 0; i < workers; i++ {
		if errs[i] != nil || results[i] != "val-shared" {
			t.Fatalf("worker %d got (%q, %v)", i, results[i], errs[i])
		}
	}
}

func TestTypedLoadingCacheRefreshIfModifiedAfter(t *testing.T) {
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	withMockClock(t, base)

	var calls int32
	done := make(chan int32, 4)

	c := NewTypedLoadingCache(func(k string) (int, error) {
		n := atomic.AddInt32(&calls, 1)
		done <- n
		return int(n), nil
	}, WithMaximumSize(10))
	defer c.Close()

	// Missing entry loads synchronously.
	c.RefreshIfModifiedAfter("k", 0)
	if n := <-done; n != 1 {
		t.Fatalf("expected initial load 1, got %d", n)
	}
	if v, ok := c.GetIfPresent("k"); !ok || v != 1 {
		t.Fatalf("expected (1, true), got (%v, %v)", v, ok)
	}

	// Older modifiedTime should not trigger a reload.
	oldTS := base.Add(-time.Minute).UnixNano()
	c.RefreshIfModifiedAfter("k", oldTS)
	select {
	case n := <-done:
		t.Fatalf("unexpected reload %d for stale modifiedTime", n)
	case <-time.After(40 * time.Millisecond):
	}

	// Newer modifiedTime should trigger an async reload.
	newTS := base.Add(time.Minute).UnixNano()
	c.RefreshIfModifiedAfter("k", newTS)
	select {
	case n := <-done:
		if n != 2 {
			t.Fatalf("expected reload 2, got %d", n)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for RefreshIfModifiedAfter reload")
	}

	if v, ok := c.GetIfPresent("k"); !ok || v != 2 {
		t.Fatalf("expected (2, true) after refresh, got (%v, %v)", v, ok)
	}
}

func TestTypedCacheNilInterfaceValues(t *testing.T) {
	c := NewTypedCache[string, error]()
	defer c.Close()

	c.Put("k", errors.New("boom"))
	c.Put("k", nil)
	if v, ok := c.GetIfPresent("k"); ok {
		t.Fatalf("expect nil Put to invalidate, got %v", v)
	}

	lc := NewTypedLoadingCache(func(string) (error, error) { return nil, nil })
	defer lc.Close()
	if _, err := lc.Get("k"); !errors.Is(err, ErrNilValue) {
		t.Fatalf("expect ErrNilValue, got %v", err)
	}
}

func TestTypedCacheClose(t *testing.T) {
	c := NewTypedCache[int, string](WithMaximumSize(10))
	c.Put(1, "one")
	if err := c.Close(); err != nil {
		t.Fatalf("expected nil error on Close, got %v", err)
	}
	// Closing a second time should be safe.
	if err := c.Close(); err != nil {
		t.Fatalf("expected nil error on second Close, got %v", err)
	}
}
