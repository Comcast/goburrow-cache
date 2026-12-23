package cache

import (
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCache(t *testing.T) {
	data := map[string]int{"1": 1, "2": 2}

	wg := sync.WaitGroup{}
	c := New(withInsertionListener(func(Key, Value) {
		wg.Done()
	}))
	defer c.Close()

	wg.Add(len(data))
	for k, v := range data {
		c.Put(k, v)
	}
	wg.Wait()

	for k, v := range data {
		val, ok := c.GetIfPresent(k)
		if !ok || val.(int) != v {
			t.Fatalf("unexpected value: %v (%v)", val, ok)
		}
	}

	keys := c.GetAllKeys()
	if len(keys) != len(data) {
		t.Fatalf("unexpected keys size: %v, want: %v", len(keys), len(data))
	} else {
		for _, k := range keys {
			if _, ok := data[k.(string)]; !ok {
				t.Fatalf("unexpected key: %v", k)
			}
		}
	}

	values := c.GetAllValues()
	if len(values) != len(data) {
		t.Fatalf("unexpected values size: %v, want: %v", len(values), len(data))
	} else {
		for _, v := range values {
			found := false
			for _, val := range data {
				if v.(int) == val {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("unexpected value: %v", v)
			}
		}
	}

	allValues := c.GetAll()
	if len(allValues) != len(data) {
		t.Fatalf("unexpected all entries size: %v, want: %v", len(allValues), len(data))
	} else {
		for k, v := range allValues {
			if val, ok := data[k.(string)]; !ok {
				t.Fatalf("unexpected key: %v", k)
			} else if val != v.(int) {
				t.Fatalf("unexpected value: %v, want: %v", v, val)
			}
		}
	}

	size := c.Size()
	if size != len(data) {
		t.Fatalf("unexpected size: %v, want: %v", size, len(data))
	}
}

func TestCacheNumericKeys(t *testing.T) {
	c := New()
	defer c.Close()

	tests := []struct {
		name  string
		key   Key
		value Value
	}{
		{"int", int(1), "int"},
		{"int8", int8(1), "int8"},
		{"int16", int16(1), "int16"},
		{"int32", int32(1), "int32"},
		{"int64", int64(1), "int64"},
		{"uint", uint(1), "uint"},
		{"uint8", uint8(1), "uint8"},
		{"uint16", uint16(1), "uint16"},
		{"uint32", uint32(1), "uint32"},
		{"uint64", uint64(1), "uint64"},
		{"uintptr", uintptr(1), "uintptr"},
		{"float32", float32(1.5), "float32"},
		{"float64", float64(1.5), "float64"},
	}

	for _, tt := range tests {
		c.Put(tt.key, tt.value)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := c.GetIfPresent(tt.key)
			if !ok {
				t.Fatalf("key %T(%v) was not found", tt.key, tt.key)
			}
			if got != tt.value {
				t.Fatalf("GetIfPresent(%T(%v)) = %v, want %v", tt.key, tt.key, got, tt.value)
			}
		})
	}
}

func TestCacheSequentialIntegerKeys(t *testing.T) {
	c := New()
	defer c.Close()

	const n = 1024
	for i := 0; i < n; i++ {
		c.Put(i, i*2)
	}
	for i := 0; i < n; i++ {
		got, ok := c.GetIfPresent(i)
		if !ok {
			t.Fatalf("key %d was not found", i)
		}
		if got != i*2 {
			t.Fatalf("GetIfPresent(%d) = %v, want %d", i, got, i*2)
		}
	}
}

func TestMaximumSize(t *testing.T) {
	max := 10
	wg := sync.WaitGroup{}
	insFunc := func(k Key, v Value) {
		wg.Done()
	}
	c := New(WithMaximumSize(max), withInsertionListener(insFunc)).(*localCache)
	defer c.Close()

	wg.Add(max)
	for i := 0; i < max; i++ {
		c.Put(i, i)
	}
	wg.Wait()
	n := cacheSize(&c.cache)
	if n != max {
		t.Fatalf("unexpected cache size: %v, want: %v", n, max)
	}
	c.onInsertion = nil
	for i := 0; i < 2*max; i++ {
		k := rand.Intn(2 * max)
		c.Put(k, k)
		time.Sleep(time.Duration(i+1) * time.Millisecond)
		n = cacheSize(&c.cache)
		if n != max {
			t.Fatalf("unexpected cache size: %v, want: %v", n, max)
		}
	}
}

func TestRemovalListener(t *testing.T) {
	removed := make(map[Key]int)
	wg := sync.WaitGroup{}
	remFunc := func(k Key, v Value) {
		removed[k] = v.(int)
		wg.Done()
	}
	insFunc := func(k Key, v Value) {
		wg.Done()
	}
	max := 3
	c := New(WithMaximumSize(max), WithRemovalListener(remFunc),
		withInsertionListener(insFunc))
	defer c.Close()

	wg.Add(max + 2)
	for i := 1; i < max+2; i++ {
		c.Put(i, i)
	}
	wg.Wait()

	if len(removed) != 1 || removed[1] != 1 {
		t.Fatalf("unexpected removed entries: %+v", removed)
	}

	wg.Add(1)
	c.Invalidate(3)
	wg.Wait()
	if len(removed) != 2 || removed[3] != 3 {
		t.Fatalf("unexpected removed entries: %+v", removed)
	}
	wg.Add(2)
	c.InvalidateAll()
	wg.Wait()
	if len(removed) != 4 || removed[2] != 2 || removed[4] != 4 {
		t.Fatalf("unexpected removed entries: %+v", removed)
	}
}

func TestClose(t *testing.T) {
	removed := 0
	wg := sync.WaitGroup{}
	remFunc := func(Key, Value) {
		removed++
		wg.Done()
	}
	insFunc := func(Key, Value) {
		wg.Done()
	}
	c := New(WithRemovalListener(remFunc), withInsertionListener(insFunc))
	n := 10
	wg.Add(n)
	for i := 0; i < n; i++ {
		c.Put(i, i)
	}
	wg.Wait()
	wg.Add(n)
	c.Close()
	wg.Wait()
	if removed != n {
		t.Fatalf("unexpected removed: %d", removed)
	}
}

func TestLoadingCache(t *testing.T) {
	loadCount := 0
	loader := func(k Key) (Value, error) {
		loadCount++
		if k.(int)%2 != 0 {
			return nil, errors.New("odd")
		}
		return k, nil
	}
	wg := sync.WaitGroup{}
	insFunc := func(Key, Value) {
		wg.Done()
	}
	c := NewLoadingCache(loader, withInsertionListener(insFunc))
	defer c.Close()
	wg.Add(1)
	v, err := c.Get(2)
	if err != nil {
		t.Fatal(err)
	}
	if v.(int) != 2 {
		t.Fatalf("unexpected get: %v", v)
	}
	if loadCount != 1 {
		t.Fatalf("unexpected load count: %v", loadCount)
	}
	wg.Wait()
	v, err = c.Get(2)
	if err != nil {
		t.Fatal(err)
	}
	if v.(int) != 2 {
		t.Fatalf("unexpected get: %v", v)
	}
	if loadCount != 1 {
		t.Fatalf("unexpected load count: %v", loadCount)
	}
	v, err = c.Get(1)
	if err == nil || err.Error() != "odd" {
		t.Fatalf("expected error: %v", err)
	}
	// Should not insert
	wg.Wait()
}

func simpleLoader(k Key) (Value, error) {
	return k, nil
}

func TestCacheStats(t *testing.T) {
	wg := sync.WaitGroup{}
	insFunc := func(Key, Value) {
		wg.Done()
	}
	c := NewLoadingCache(simpleLoader, withInsertionListener(insFunc))
	defer c.Close()

	wg.Add(1)
	_, err := c.Get("x")
	if err != nil {
		t.Fatal(err)
	}
	var st Stats
	c.Stats(&st)
	if st.MissCount != 1 || st.LoadSuccessCount != 1 || st.TotalLoadTime <= 0 {
		t.Fatalf("unexpected stats: %+v", st)
	}
	wg.Wait()
	_, err = c.Get("x")
	if err != nil {
		t.Fatal(err)
	}
	c.Stats(&st)
	if st.HitCount != 1 {
		t.Fatalf("unexpected stats: %+v", st)
	}
}

func TestExpireAfterAccess(t *testing.T) {
	wg := sync.WaitGroup{}
	fn := func(k Key, v Value) {
		wg.Done()
	}
	mockTime := newMockTime()
	currentTime = mockTime.now
	c := New(WithExpireAfterAccess(1*time.Second), WithRemovalListener(fn),
		withInsertionListener(fn)).(*localCache)
	defer c.Close()

	wg.Add(1)
	c.Put(1, 1)
	wg.Wait()

	mockTime.add(1 * time.Second)
	wg.Add(2)
	c.Put(2, 2)
	c.Put(3, 3)
	wg.Wait()
	n := cacheSize(&c.cache)
	if n != 3 {
		wg.Add(n)
		t.Fatalf("unexpected cache size: %d, want: %d", n, 3)
	}

	mockTime.add(1 * time.Nanosecond)
	wg.Add(2)
	c.Put(4, 4)
	wg.Wait()
	n = cacheSize(&c.cache)
	wg.Add(n)
	if n != 3 {
		t.Fatalf("unexpected cache size: %d, want: %d", n, 3)
	}
	_, ok := c.GetIfPresent(1)
	if ok {
		t.Fatalf("unexpected entry status: %v, want: %v", ok, false)
	}
}

func TestExpireAfterWrite(t *testing.T) {
	loadCount := 0
	loader := func(k Key) (Value, error) {
		loadCount++
		return loadCount, nil
	}
	wg := sync.WaitGroup{}
	insFunc := func(Key, Value) {
		wg.Done()
	}
	mockTime := newMockTime()
	currentTime = mockTime.now
	c := NewLoadingCache(loader, WithExpireAfterWrite(1*time.Second),
		withInsertionListener(insFunc))
	defer c.Close()
	// New value
	wg.Add(1)
	v, err := c.Get("refresh")
	if err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if v.(int) != 1 || loadCount != 1 {
		t.Fatalf("unexpected load count: %v value=%v, want: %v value=%v", loadCount, v, 1, 1)
	}
	// Within 1s, the value should not yet expired.
	mockTime.add(1 * time.Second)
	v, err = c.Get("refresh")
	if err != nil {
		t.Fatal(err)
	}
	if v.(int) != 1 || loadCount != 1 {
		t.Fatalf("unexpected load count: %v value=%v, want: %v value=%v", loadCount, v, 1, 1)
	}
	// After 1s, the value should be expired and refresh triggered.
	mockTime.add(1 * time.Nanosecond)
	wg.Add(1)
	v, err = c.Get("refresh")
	if err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if v.(int) != 1 || loadCount != 2 {
		t.Fatalf("unexpected load count: %v value=%v, want: %v value=%v", loadCount, v, 2, 1)
	}
	// New value is loaded.
	v, err = c.Get("refresh")
	if err != nil {
		t.Fatal(err)
	}
	if v.(int) != 2 || loadCount != 2 {
		t.Fatalf("unexpected load count: %v value=%v, want: %v value=%v", loadCount, v, 2, 2)
	}
}

func TestRefreshAterWrite(t *testing.T) {
	var mutex sync.Mutex
	loaded := make(map[int]int)
	loader := func(k Key) (Value, error) {
		mutex.Lock()
		n := loaded[k.(int)]
		n++
		loaded[k.(int)] = n
		mutex.Unlock()
		return n, nil
	}
	wg := sync.WaitGroup{}
	insFunc := func(Key, Value) {
		wg.Done()
	}
	mockTime := newMockTime()
	currentTime = mockTime.now
	c := NewLoadingCache(loader, WithExpireAfterAccess(4*time.Second), WithRefreshAfterWrite(2*time.Second),
		WithReloader(&syncReloader{loader}), withInsertionListener(insFunc))
	defer c.Close()

	wg.Add(3)
	v, err := c.Get(1)
	if err != nil || v.(int) != 1 {
		t.Fatalf("unexpected get: %v %v", v, err)
	}
	// 3s
	mockTime.add(3 * time.Second)
	v, err = c.Get(2)
	if err != nil || v.(int) != 1 {
		t.Fatalf("unexpected get: %v %v", v, err)
	}
	wg.Wait()
	if loaded[1] != 2 || loaded[2] != 1 {
		t.Fatalf("unexpected loaded: %v", loaded)
	}
	v, err = c.Get(1)
	if err != nil || v.(int) != 2 {
		t.Fatalf("unexpected get: %v %v", v, err)
	}
	// 8s
	mockTime.add(5 * time.Second)
	wg.Add(1)
	v, err = c.Get(1)
	if err != nil || v.(int) != 3 {
		t.Fatalf("unexpected get: %v %v", v, err)
	}
}

func TestRefreshIfModifiedAfter(t *testing.T) {
	loadCount := 0
	loader := func(k Key) (Value, error) {
		loadCount++
		return loadCount, nil
	}
	wg := sync.WaitGroup{}
	insFunc := func(Key, Value) {
		wg.Done()
	}
	mockTime := newMockTime()
	currentTime = mockTime.now
	c := NewLoadingCache(loader, WithRefreshAfterWrite(1*time.Minute),
		WithReloader(&syncReloader{loader}), withInsertionListener(insFunc))
	defer c.Close()

	key := "mykey"

	// 1. Entry does not exist, should load synchronously.
	wg.Add(1)
	c.RefreshIfModifiedAfter(key, mockTime.now().UnixNano())
	wg.Wait()

	if loadCount != 1 {
		t.Fatalf("expected loadCount to be 1 after initial load, got %d", loadCount)
	}

	// 2. Entry exists, but modifiedTime is not after entry's write time. Should not refresh.
	c.RefreshIfModifiedAfter(key, mockTime.now().Add(-1*time.Millisecond).UnixNano()) // modified time is before write time
	// No wg.Add/Wait as it should be synchronous and do nothing.
	if loadCount != 1 {
		t.Fatalf("expected loadCount to be 1 when not modified, got %d", loadCount)
	}

	// 3. Entry exists, and modifiedTime is after entry's write time. Should refresh.
	wg.Add(1)
	c.RefreshIfModifiedAfter(key, mockTime.now().Add(1*time.Millisecond).UnixNano()) // modified time is after write time
	wg.Wait()
	if loadCount != 2 {
		t.Fatalf("expected loadCount to be 2 after refresh, got %d", loadCount)
	}

	// 4. Manually put new value, then refresh with old modifiedTime, should not refresh.
	key2 := "mykey2"

	wg.Add(1)
	c.Put(key2, 1)
	wg.Wait()
	v, err := c.Get(key2)
	if err != nil || v.(int) != 1 {
		t.Fatalf("unexpected get: %v %v", v, err)
	}

	c.RefreshIfModifiedAfter(key2, mockTime.now().UnixNano()) // modified time is the same as write time
	// No wg.Add/Wait as it should be synchronous and do nothing.
	if loadCount != 2 {
		t.Fatalf("expected loadCount to be 2 when not modified, got %d", loadCount)
	}

	wg.Add(1)
	c.RefreshIfModifiedAfter(key, mockTime.now().Add(1*time.Millisecond).UnixNano()) // modified time is after write time
	wg.Wait()
	if loadCount != 3 {
		t.Fatalf("expected loadCount to be 3 after refresh, got %d", loadCount)
	}
}

func TestGetIfPresentExpired(t *testing.T) {
	wg := sync.WaitGroup{}
	insFunc := func(Key, Value) {
		wg.Done()
	}
	c := New(WithExpireAfterWrite(1*time.Second), withInsertionListener(insFunc))
	defer c.Close()

	mockTime := newMockTime()
	currentTime = mockTime.now

	v, ok := c.GetIfPresent(0)
	if ok {
		t.Fatalf("expect not present, actual: %v %v", v, ok)
	}
	wg.Add(1)
	c.Put(0, "0")
	v, ok = c.GetIfPresent(0)
	if !ok || v.(string) != "0" {
		t.Fatalf("expect present, actual: %v %v", v, ok)
	}
	wg.Wait()
	mockTime.add(2 * time.Second)
	v, ok = c.GetIfPresent(0)
	if ok {
		t.Fatalf("expect not present, actual: %v %v", v, ok)
	}
}

func TestLoadingAsyncReload(t *testing.T) {
	var val Value
	loader := func(k Key) (Value, error) {
		if val == nil {
			return nil, errors.New("nil")
		}
		return val, nil
	}
	mockTime := newMockTime()
	currentTime = mockTime.now
	c := NewLoadingCache(loader, WithExpireAfterWrite(5*time.Millisecond),
		WithReloader(&syncReloader{loader}))
	defer c.Close()

	val = "a"
	v, err := c.Get(1)
	if err != nil || v != val {
		t.Fatalf("unexpected get %v %v", v, err)
	}
	mockTime.add(50 * time.Millisecond)
	val = "b"
	v, err = c.Get(1)
	if err != nil || v != val {
		t.Fatalf("unexpected get %v %v", v, err)
	}
	val = nil
	v, err = c.Get(2)
	if v != nil || err == nil || err.Error() != "nil" {
		t.Fatalf("expect error: actual %v %v", v, err)
	}
}

func TestLoadingRefresh(t *testing.T) {
	count := 0
	c := NewLoadingCache(func(key Key) (Value, error) {
		count++
		return count, nil
	})
	defer c.Close()

	for i := 10; i > 0; i-- {
		v, _ := c.Get(1)
		if v.(int) != 1 {
			t.Fatalf("expect value loaded, actual: %v", v)
		}
		v, ok := c.GetIfPresent(1)
		if !ok || v != 1 {
			t.Fatalf("expect value present, actual: %v %v", v, ok)
		}
	}
	c.Refresh(2)
	v, _ := c.Get(2)
	if v.(int) != 2 {
		t.Fatalf("expect new value loaded, actual: %v", v)
	}
	c.Put(2, 3)
	v, _ = c.Get(2)
	if v.(int) != 3 {
		t.Fatalf("expect new value, actual: %v", v)
	}
}

func TestNilValues(t *testing.T) {
	var returnNil atomic.Bool
	c := NewLoadingCache(func(key Key) (Value, error) {
		if returnNil.Load() {
			return nil, nil
		}
		return "loaded", nil
	})
	defer c.Close()

	// Put(k, nil) invalidates instead of storing nil.
	c.Put("p", 1)
	c.Put("p", nil)
	if v, ok := c.GetIfPresent("p"); ok {
		t.Fatalf("expect nil Put to invalidate, got %v", v)
	}

	// A loader returning nil is a load error and is not cached.
	returnNil.Store(true)
	if v, err := c.Get("g"); err != ErrNilValue || v != nil {
		t.Fatalf("expect (nil, ErrNilValue), got (%v, %v)", v, err)
	}
	if _, ok := c.GetIfPresent("g"); ok {
		t.Fatal("expect nil loader result not cached")
	}

	// An async refresh returning nil keeps the old value.
	returnNil.Store(false)
	if _, err := c.Get("r"); err != nil {
		t.Fatal(err)
	}
	returnNil.Store(true)
	c.Refresh("r")
	var st Stats
	for deadline := time.Now().Add(time.Second); ; {
		c.Stats(&st)
		if st.LoadErrorCount == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for refresh, stats: %s", st.String())
		}
		time.Sleep(time.Millisecond)
	}
	if v, ok := c.GetIfPresent("r"); !ok || v != "loaded" {
		t.Fatalf("expect old value kept after nil refresh, got (%v, %v)", v, ok)
	}
}

func TestCloseMultiple(t *testing.T) {
	c := New()
	start := make(chan bool)
	const n = 10
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			<-start
			c.Close()
		}()
	}
	close(start)
	wg.Wait()
	// Should not panic
	c.GetIfPresent(0)
	c.Put(1, 1)
	c.Invalidate(0)
	c.InvalidateAll()
	c.Close()
}

func TestSingleflightKey(t *testing.T) {
	type customKey struct {
		ID int
	}

	tests := []struct {
		name     string
		input    Key
		expected string
	}{
		// Signed Integers
		{name: "int key", input: int(-42), expected: "int:-42"},
		{name: "int64 key", input: int64(123456789), expected: "int64:123456789"},
		{name: "int32 key", input: int32(100), expected: "int32:100"},
		{name: "int16 key", input: int16(-32000), expected: "int16:-32000"},
		{name: "int8 key", input: int8(-128), expected: "int8:-128"},

		// Unsigned Integers
		{name: "uint key", input: uint(42), expected: "uint:42"},
		{name: "uint64 key", input: uint64(9876543210), expected: "uint64:9876543210"},
		{name: "uint32 key", input: uint32(200), expected: "uint32:200"},
		{name: "uint16 key", input: uint16(65000), expected: "uint16:65000"},
		{name: "uint8 key", input: uint8(255), expected: "uint8:255"},

		// Fallback: Custom Structs / Complex Types
		{name: "custom struct key", input: customKey{ID: 10}, expected: "cache.customKey:{10}"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := singleflightKey(tt.input)
			if got != tt.expected {
				t.Errorf("singleflightKey(%v) = %q; want %q", tt.input, got, tt.expected)
			}
		})
	}
}

func TestSingleflightGroupSeparation(t *testing.T) {
	c := newLocalCache()

	// String keys use their own group with the key itself.
	g, k := c.singleflightGroup("cache-key-1")
	if g != &c.loadGroupString || k != "cache-key-1" {
		t.Errorf("string key group = %p, %q; want loadGroupString, %q", g, k, "cache-key-1")
	}

	// A string key that looks like an encoded int key must not coalesce
	// with that int key.
	gs, ks := c.singleflightGroup("int:1")
	gi, ki := c.singleflightGroup(int(1))
	if ks != ki {
		t.Fatalf("expected encoded keys to match for this test, got %q and %q", ks, ki)
	}
	if gs == gi {
		t.Errorf("string %q and int(1) share a singleflight group; loads would wrongly coalesce", ks)
	}
}

// waitForTest fails the test if done is not closed within the timeout.
// The timeout is only a deadlock guard; synchronization is via channels.
func waitForTest(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// TestCloseProcessesQueuedEventsInOrder queues more write events than one
// processEntries batch, then closes the cache. Every queued insertion must
// be processed, in send order, before Close returns and removes entries.
func TestCloseProcessesQueuedEventsInOrder(t *testing.T) {
	type callback struct {
		kind string
		key  int
	}
	var mu sync.Mutex
	var callbacks []callback
	record := func(kind string) Func {
		return func(k Key, v Value) {
			mu.Lock()
			callbacks = append(callbacks, callback{kind, k.(int)})
			mu.Unlock()
		}
	}
	c := New(withInsertionListener(record("insert")),
		WithRemovalListener(record("remove")))

	const n = eventBatchMax + 44
	for i := 0; i < n; i++ {
		c.Put(i, i)
	}
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		c.Close()
	}()
	waitForTest(t, closed, "cache Close")

	mu.Lock()
	defer mu.Unlock()
	if len(callbacks) != 2*n {
		t.Fatalf("unexpected callback count: %d, want %d", len(callbacks), 2*n)
	}
	// All insertions come first, in the order the Puts were sent; the
	// removals from Close follow (their relative order is policy order).
	for i := 0; i < n; i++ {
		if callbacks[i].kind != "insert" || callbacks[i].key != i {
			t.Fatalf("callback %d = %+v, want insert of %d", i, callbacks[i], i)
		}
	}
	removed := make(map[int]bool, n)
	for _, cb := range callbacks[n:] {
		if cb.kind != "remove" {
			t.Fatalf("unexpected callback after insertions: %+v", cb)
		}
		removed[cb.key] = true
	}
	if len(removed) != n {
		t.Fatalf("removed %d distinct keys, want %d", len(removed), n)
	}
}

// TestFullEventBufferDoesNotDeadlock blocks the consumer in the first
// insertion callback, fills the event channel completely so senders block,
// then releases the consumer. All events must drain in order and Close
// must return.
func TestFullEventBufferDoesNotDeadlock(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseConsumer := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseConsumer()

	var mu sync.Mutex
	var inserted []int
	c := New(withInsertionListener(func(k Key, v Value) {
		mu.Lock()
		inserted = append(inserted, k.(int))
		mu.Unlock()
		if k.(int) == 0 {
			close(entered)
			<-release
		}
	})).(*localCache)

	c.Put(0, 0)
	waitForTest(t, entered, "consumer to block in insertion callback")

	// More puts than the channel can hold: the sender goroutine blocks in
	// sendEvent once the buffer is full.
	n := chanBufSize + 128
	putsDone := make(chan struct{})
	go func() {
		defer close(putsDone)
		for i := 1; i < n; i++ {
			c.Put(i, i)
		}
	}()
	deadline := time.Now().Add(10 * time.Second)
	for len(c.events) < chanBufSize {
		select {
		case <-putsDone:
			t.Fatal("puts finished without filling the event buffer")
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("event buffer never filled: len=%d, want %d", len(c.events), chanBufSize)
		}
		time.Sleep(time.Millisecond)
	}

	releaseConsumer()
	waitForTest(t, putsDone, "blocked puts to drain")

	closed := make(chan struct{})
	go func() {
		defer close(closed)
		c.Close()
	}()
	waitForTest(t, closed, "cache Close")

	mu.Lock()
	defer mu.Unlock()
	if len(inserted) != n {
		t.Fatalf("inserted %d entries, want %d", len(inserted), n)
	}
	for i, k := range inserted {
		if k != i {
			t.Fatalf("insertion %d was key %d, want in-order %d", i, k, i)
		}
	}
}

// TestCoalescedLoadCountsOneSuccess checks that a thundering herd on one
// missing key runs the loader once and records exactly one load success,
// not one per waiting caller.
func TestCoalescedLoadCountsOneSuccess(t *testing.T) {
	var loaderCalls int32
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce sync.Once
	loader := func(k Key) (Value, error) {
		atomic.AddInt32(&loaderCalls, 1)
		enteredOnce.Do(func() { close(entered) })
		<-release
		return "value", nil
	}
	c := NewLoadingCache(loader)
	defer c.Close()

	const herd = 50
	var ready, done sync.WaitGroup
	ready.Add(herd)
	done.Add(herd)
	errs := make(chan error, herd)
	for i := 0; i < herd; i++ {
		go func() {
			defer done.Done()
			ready.Done()
			v, err := c.Get("shared-key")
			if err == nil && v.(string) != "value" {
				err = errors.New("unexpected loaded value")
			}
			errs <- err
		}()
	}
	ready.Wait()
	waitForTest(t, entered, "loader to start")
	// Give every goroutine time to join the in-flight load before
	// releasing it, so the herd really coalesces.
	time.Sleep(50 * time.Millisecond)
	close(release)

	finished := make(chan struct{})
	go func() {
		defer close(finished)
		done.Wait()
	}()
	waitForTest(t, finished, "herd to finish")
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}

	if got := atomic.LoadInt32(&loaderCalls); got != 1 {
		t.Fatalf("loader called %d times, want 1", got)
	}
	var st Stats
	c.Stats(&st)
	if st.LoadSuccessCount != 1 {
		t.Fatalf("LoadSuccessCount = %d, want 1 (stats: %+v)", st.LoadSuccessCount, st)
	}
	if st.LoadErrorCount != 0 {
		t.Fatalf("LoadErrorCount = %d, want 0", st.LoadErrorCount)
	}
}

// TestExpireAfterWriteStillExpires guards the config-gated clock skipping:
// with expire-after-write configured, entries must actually expire.
func TestExpireAfterWriteStillExpires(t *testing.T) {
	mockTime := newMockTime()
	currentTime = mockTime.now
	defer func() { currentTime = time.Now }()

	removed := make(chan Key, 1)
	c := New(WithExpireAfterWrite(time.Second),
		WithRemovalListener(func(k Key, v Value) { removed <- k }))
	defer c.Close()

	c.Put("k", "v")
	mockTime.add(500 * time.Millisecond)
	if v, ok := c.GetIfPresent("k"); !ok || v.(string) != "v" {
		t.Fatalf("entry expired early: %v %v", v, ok)
	}
	// Access does not extend expire-after-write.
	mockTime.add(600 * time.Millisecond)
	if v, ok := c.GetIfPresent("k"); ok {
		t.Fatalf("entry did not expire after write: %v", v)
	}
	select {
	case k := <-removed:
		if k.(string) != "k" {
			t.Fatalf("removed key = %v, want k", k)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for expiry removal callback")
	}
}

// TestExpireAfterAccessStillExpires guards the config-gated clock
// skipping: with expire-after-access configured, access times must be
// maintained and entries must expire once access stops.
func TestExpireAfterAccessStillExpires(t *testing.T) {
	mockTime := newMockTime()
	currentTime = mockTime.now
	defer func() { currentTime = time.Now }()

	c := New(WithExpireAfterAccess(time.Second))
	defer c.Close()

	c.Put("k", "v")
	// Each access within the window extends the entry's life.
	for i := 0; i < 3; i++ {
		mockTime.add(600 * time.Millisecond)
		if v, ok := c.GetIfPresent("k"); !ok || v.(string) != "v" {
			t.Fatalf("entry expired despite access %d: %v %v", i, v, ok)
		}
	}
	mockTime.add(1100 * time.Millisecond)
	if v, ok := c.GetIfPresent("k"); ok {
		t.Fatalf("entry did not expire after access stopped: %v", v)
	}
}

func BenchmarkGetSame(b *testing.B) {
	c := New()
	defer c.Close()

	c.Put("*", "*")
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			c.GetIfPresent("*")
		}
	})
}

func cacheSize(c *cache) int {
	length := 0
	c.walk(func(*entry) {
		length++
	})
	return length
}

// mockTime is used for tests which required current system time.
type mockTime struct {
	mu    sync.RWMutex
	value time.Time
}

func newMockTime() *mockTime {
	return &mockTime{
		value: time.Now(),
	}
}

func (t *mockTime) add(d time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.value = t.value.Add(d)
}

func (t *mockTime) now() time.Time {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.value
}

type syncReloader struct {
	loaderFn LoaderFunc
}

func (s *syncReloader) Reload(k Key, v Value, setFn func(Value, error)) {
	v, err := s.loaderFn(k)
	setFn(v, err)
}

func (s *syncReloader) Close() error {
	return nil
}

// TestGetAfterInvalidateLoadsFreshValue checks that Get never serves the
// value of an entry that was invalidated but not yet removed.
func TestGetAfterInvalidateLoadsFreshValue(t *testing.T) {
	c := NewLoadingCache(func(k Key) (Value, error) {
		return "fresh", nil
	})
	defer c.Close()

	c.Put(1, "old")
	c.Invalidate(1)
	v, err := c.Get(1)
	if err != nil || v != "fresh" {
		t.Fatalf("Get after Invalidate = %v, %v; want fresh, nil", v, err)
	}
}

// TestPutAfterInvalidateKeepsNewValue checks that a Put made before the
// invalidated entry is removed is not lost along with it.
func TestPutAfterInvalidateKeepsNewValue(t *testing.T) {
	var mu sync.Mutex
	var removed []Value
	inserted := make(chan struct{})
	c := New(
		WithRemovalListener(func(k Key, v Value) {
			mu.Lock()
			removed = append(removed, v)
			mu.Unlock()
		}),
		withInsertionListener(func(k Key, v Value) {
			if v == "new" {
				close(inserted)
			}
		}))
	defer c.Close()

	c.Put(1, "old")
	c.Invalidate(1)
	c.Put(1, "new")
	if v, ok := c.GetIfPresent(1); !ok || v != "new" {
		t.Fatalf("GetIfPresent before removal = %v, %v; want new, true", v, ok)
	}

	// Events are processed in order, so once "new" is inserted the old
	// entry's write and delete events have been processed too.
	waitForTest(t, inserted, "insertion of the new value")
	if v, ok := c.GetIfPresent(1); !ok || v != "new" {
		t.Fatalf("GetIfPresent after removal = %v, %v; want new, true", v, ok)
	}
	if n := c.Size(); n != 1 {
		t.Fatalf("Size = %d, want 1", n)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, v := range removed {
		if v != "old" {
			t.Fatalf("removal listener got %v, want only old", v)
		}
	}
}

// TestInvalidateThenGetConcurrent checks under concurrency that once a
// goroutine's Invalidate returns, its own later Get never returns the value
// it wrote just before invalidating.
func TestInvalidateThenGetConcurrent(t *testing.T) {
	type token struct{ id int }
	// The maximum size stays well above the 16 keys used, so writes are
	// never deferred for capacity, while TinyLFU's 10-entry admission window
	// keeps moving entries into its main space.
	for _, policy := range []string{"lru", "slru", "tinylfu"} {
		t.Run(policy, func(t *testing.T) {
			// Values of one key must share a type (entry.value is an
			// atomic.Value), so the loader returns a token too.
			loaded := &token{id: -1}
			c := NewLoadingCache(func(k Key) (Value, error) {
				return loaded, nil
			}, WithPolicy(policy), WithMaximumSize(1000))
			defer c.Close()

			var wg sync.WaitGroup
			for g := 0; g < 8; g++ {
				wg.Add(1)
				go func(g int) {
					defer wg.Done()
					for i := 0; i < 2000; i++ {
						k := (g + i) % 16
						tok := &token{id: i}
						c.Put(k, tok)
						c.Invalidate(k)
						if v, _ := c.Get(k); v == tok {
							t.Errorf("Get(%d) returned the value written before Invalidate", k)
							return
						}
					}
				}(g)
			}
			wg.Wait()
		})
	}
}
