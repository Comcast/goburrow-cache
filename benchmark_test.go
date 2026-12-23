package cache

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Comcast/goburrow-cache/synthetic"
)

const (
	testMaxSize        = 512
	benchmarkThreshold = 100
)

type sameGenerator int

func (g sameGenerator) Int() int {
	return int(g)
}

func BenchmarkSame(b *testing.B) {
	g := sameGenerator(1)
	benchmarkCache(b, g)
}

func BenchmarkUniform(b *testing.B) {
	distintKeys := testMaxSize * 2
	g := synthetic.Uniform(0, distintKeys)
	benchmarkCache(b, g)
}

func BenchmarkUniformLess(b *testing.B) {
	distintKeys := testMaxSize
	g := synthetic.Uniform(0, distintKeys)
	benchmarkCache(b, g)
}

func BenchmarkCounter(b *testing.B) {
	g := synthetic.Counter(0)
	benchmarkCache(b, g)
}

func BenchmarkExponential(b *testing.B) {
	g := synthetic.Exponential(1.0)
	benchmarkCache(b, g)
}

func BenchmarkZipf(b *testing.B) {
	items := testMaxSize * 10
	g := synthetic.Zipf(0, items, 1.01)
	benchmarkCache(b, g)
}

func BenchmarkHotspot(b *testing.B) {
	items := testMaxSize * 2
	g := synthetic.Hotspot(0, items, 0.25)
	benchmarkCache(b, g)
}

func benchmarkCache(b *testing.B, g synthetic.Generator) {
	c := New(WithMaximumSize(testMaxSize))
	defer c.Close()

	intCh := make(chan int, 100)
	go func(n int) {
		for i := 0; i < n; i++ {
			intCh <- g.Int()
		}
	}(b.N)
	defer close(intCh)

	if b.N > benchmarkThreshold {
		defer printStats(b, c, time.Now())
	}

	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			k := <-intCh
			_, ok := c.GetIfPresent(k)
			if !ok {
				c.Put(k, k)
			}
		}
	})
}

// BenchmarkLoadingCacheConcurrentMiss measures thundering herd: many goroutines
// hitting the same uncached key simultaneously.
func BenchmarkLoadingCacheConcurrentMiss(b *testing.B) {
	const concurrency = 50
	var loaderCalls int64
	loader := func(k Key) (Value, error) {
		atomic.AddInt64(&loaderCalls, 1)
		time.Sleep(1 * time.Millisecond)
		return k, nil
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := NewLoadingCache(loader, WithMaximumSize(testMaxSize))
		var wg sync.WaitGroup
		wg.Add(concurrency)
		for j := 0; j < concurrency; j++ {
			go func() {
				defer wg.Done()
				c.Get("shared-key")
			}()
		}
		wg.Wait()
		c.Close()
	}
	b.ReportMetric(float64(loaderCalls)/float64(b.N), "loader-calls/op")
}

// BenchmarkTypedLoadingCacheConcurrentMiss measures the typed API on the same
// thundering-herd workload as BenchmarkLoadingCacheConcurrentMiss.
func BenchmarkTypedLoadingCacheConcurrentMiss(b *testing.B) {
	const concurrency = 50
	var loaderCalls int64
	loader := func(k string) (string, error) {
		atomic.AddInt64(&loaderCalls, 1)
		time.Sleep(1 * time.Millisecond)
		return k, nil
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := NewTypedLoadingCache(loader, WithMaximumSize(testMaxSize))
		var wg sync.WaitGroup
		wg.Add(concurrency)
		for j := 0; j < concurrency; j++ {
			go func() {
				defer wg.Done()
				c.Get("shared-key")
			}()
		}
		wg.Wait()
		c.Close()
	}
	b.ReportMetric(float64(loaderCalls)/float64(b.N), "loader-calls/op")
}

// BenchmarkZipfStringKeys is BenchmarkZipf with string keys, so the XXH3
// string hashing path is measured at cache level, not just in isolation.
// Keys and the access sequence are pre-generated outside the timed loop;
// goroutines claim the sequence in chunks to avoid a shared channel or a
// contended atomic per operation.
func BenchmarkZipfStringKeys(b *testing.B) {
	items := testMaxSize * 10
	keys := make([]string, items)
	for i := range keys {
		keys[i] = fmt.Sprintf("cache-key-%05d", i)
	}
	const sequenceLen = 1 << 20
	sequence := make([]int, sequenceLen)
	// Zipf's max is inclusive, hence items-1.
	g := synthetic.Zipf(0, items-1, 1.01)
	for i := range sequence {
		sequence[i] = g.Int()
	}

	c := New(WithMaximumSize(testMaxSize))
	defer c.Close()
	if b.N > benchmarkThreshold {
		defer printStats(b, c, time.Now())
	}

	var next uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		const chunk = 1024
		i := int(atomic.AddUint64(&next, chunk)) - chunk
		end := i + chunk
		for pb.Next() {
			if i >= end {
				i = int(atomic.AddUint64(&next, chunk)) - chunk
				end = i + chunk
			}
			k := keys[sequence[i&(sequenceLen-1)]]
			i++
			if _, ok := c.GetIfPresent(k); !ok {
				c.Put(k, k)
			}
		}
	})
}

// BenchmarkHitOnlyParallel measures pure hit throughput on a pre-populated
// cache: no misses, no puts, no evictions. It exposes how hit throughput
// scales with goroutine count (run with -cpu=1,2,4,...), which is where
// the single event-consumer goroutine and stats counters show up.
func BenchmarkHitOnlyParallel(b *testing.B) {
	b.Run("IntKeys", func(b *testing.B) {
		keys := make([]int, testMaxSize)
		for i := range keys {
			keys[i] = i
		}
		benchmarkHitOnly(b, keys)
	})
	b.Run("StringKeys", func(b *testing.B) {
		keys := make([]string, testMaxSize)
		for i := range keys {
			keys[i] = fmt.Sprintf("cache-key-%05d", i)
		}
		benchmarkHitOnly(b, keys)
	})
}

func benchmarkHitOnly[K comparable](b *testing.B, keys []K) {
	var inserted int64
	c := New(WithMaximumSize(2*len(keys)),
		withInsertionListener(func(Key, Value) {
			atomic.AddInt64(&inserted, 1)
		}))
	defer c.Close()
	for i, k := range keys {
		c.Put(k, i)
	}
	// Wait for the consumer to drain the insertion events so the timed
	// loop starts from a quiet queue.
	deadline := time.Now().Add(10 * time.Second)
	for atomic.LoadInt64(&inserted) < int64(len(keys)) {
		if time.Now().After(deadline) {
			b.Fatal("timed out waiting for cache to populate")
		}
		time.Sleep(time.Millisecond)
	}

	var seed uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		// Stagger starting offsets so goroutines do not march in lockstep
		// over the same keys.
		i := int(atomic.AddUint64(&seed, 97))
		for pb.Next() {
			k := keys[i&(len(keys)-1)]
			i++
			if _, ok := c.GetIfPresent(k); !ok {
				b.Error("expected hit, got miss")
				return
			}
		}
	})
}

// BenchmarkTypedHitOnlyParallel is the typed equivalent of
// BenchmarkHitOnlyParallel.
func BenchmarkTypedHitOnlyParallel(b *testing.B) {
	b.Run("IntKeys", func(b *testing.B) {
		keys := make([]int, testMaxSize)
		for i := range keys {
			keys[i] = i
		}
		benchmarkTypedHitOnly(b, keys)
	})
	b.Run("StringKeys", func(b *testing.B) {
		keys := make([]string, testMaxSize)
		for i := range keys {
			keys[i] = fmt.Sprintf("cache-key-%05d", i)
		}
		benchmarkTypedHitOnly(b, keys)
	})
}

func benchmarkTypedHitOnly[K comparable](b *testing.B, keys []K) {
	var inserted int64
	c := NewTypedCache[K, int](WithMaximumSize(2*len(keys)),
		withInsertionListener(func(Key, Value) {
			atomic.AddInt64(&inserted, 1)
		}))
	defer c.Close()
	for i, k := range keys {
		c.Put(k, i)
	}
	deadline := time.Now().Add(10 * time.Second)
	for atomic.LoadInt64(&inserted) < int64(len(keys)) {
		if time.Now().After(deadline) {
			b.Fatal("timed out waiting for cache to populate")
		}
		time.Sleep(time.Millisecond)
	}

	var seed uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := int(atomic.AddUint64(&seed, 97))
		for pb.Next() {
			k := keys[i&(len(keys)-1)]
			i++
			if _, ok := c.GetIfPresent(k); !ok {
				b.Error("expected hit, got miss")
				return
			}
		}
	})
}

func BenchmarkTypedGetAllValues(b *testing.B) {
	c := NewTypedCache[int, int](WithMaximumSize(testMaxSize))
	defer c.Close()
	for i := 0; i < testMaxSize; i++ {
		c.Put(i, i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = c.GetAllValues()
	}
}

func printStats(b *testing.B, c Cache, start time.Time) {
	dur := time.Since(start)

	var st Stats
	c.Stats(&st)

	b.Logf("total: %d (%s), hits: %d (%.2f%%), misses: %d (%.2f%%), evictions: %d\n",
		st.RequestCount(), dur,
		st.HitCount, st.HitRate()*100.0,
		st.MissCount, st.MissRate()*100.0,
		st.EvictionCount)
}
