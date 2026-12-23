package main

import (
	"fmt"
	"math/rand"
	"time"

	"github.com/Comcast/goburrow-cache"
)

func main() {
	typedLoad := func(k int) (string, error) {
		fmt.Printf("loading %v\n", k)
		time.Sleep(500 * time.Millisecond)
		return fmt.Sprintf("%d-%d", k, time.Now().Unix()), nil
	}
	untypedLoad := func(k cache.Key) (cache.Value, error) {
		return typedLoad(k.(int))
	}
	remove := func(k cache.Key, v cache.Value) {
		fmt.Printf("removed %v (%v)\n", k, v)
	}

	typedCache := cache.NewTypedLoadingCache(typedLoad,
		cache.WithMaximumSize(1000),
		cache.WithExpireAfterAccess(30*time.Second),
		cache.WithRefreshAfterWrite(20*time.Second),
		cache.WithRemovalListener(remove),
	)
	defer typedCache.Close()

	untypedCache := cache.NewLoadingCache(untypedLoad,
		cache.WithMaximumSize(1000),
		cache.WithExpireAfterAccess(30*time.Second),
		cache.WithRefreshAfterWrite(20*time.Second),
		cache.WithRemovalListener(remove),
	)
	defer untypedCache.Close()

	getTicker := time.Tick(2 * time.Second)
	reportTicker := time.Tick(30 * time.Second)
	typed := true
	for {
		select {
		case <-getTicker:
			k := rand.Intn(100)
			if typed {
				// Get returns a string, so no type assertion is needed.
				v, _ := typedCache.Get(k)
				fmt.Printf("typed get %v: %v\n", k, v)
			} else {
				// Get returns a Value (interface{}), so the concrete type must
				// be asserted before using it as a string.
				v, _ := untypedCache.Get(k)
				fmt.Printf("untyped get %v: %v\n", k, v.(string))
			}
			typed = !typed
		case <-reportTicker:
			printStats("typed", typedCache)
			printStats("untyped", untypedCache)
		}
	}
}

func printStats(name string, c interface {
	Stats(*cache.Stats)
}) {
	st := cache.Stats{}
	c.Stats(&st)
	fmt.Printf("%s total: %d, hits: %d (%.2f%%), misses: %d (%.2f%%), evictions: %d, load: %s (%s)\n",
		name, st.RequestCount(), st.HitCount, st.HitRate()*100.0, st.MissCount, st.MissRate()*100.0,
		st.EvictionCount, st.TotalLoadTime, st.AverageLoadPenalty())
}
