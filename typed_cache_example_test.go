package cache_test

import (
	"errors"
	"fmt"
	"time"

	"github.com/Comcast/goburrow-cache"
)

type Config struct {
	ID    string
	Value string
}

var errNotFound = errors.New("not found")

// This example loads values from a database on cache misses. The map stands
// in for the database.
func ExampleNewTypedLoadingCache() {
	db := map[string]*Config{
		"a": {ID: "a", Value: "alpha"},
	}
	loader := func(id string) (*Config, error) {
		fmt.Println("loading", id)
		cfg, ok := db[id]
		if !ok {
			// Errors are returned by Get and are not cached.
			return nil, errNotFound
		}
		return cfg, nil
	}

	c := cache.NewTypedLoadingCache(loader,
		cache.WithMaximumSize(1000),
		cache.WithExpireAfterWrite(10*time.Minute),
	)
	defer c.Close()

	// Miss: calls the loader and caches the result.
	cfg, err := c.Get("a")
	fmt.Println(cfg.Value, err)

	// Hit: served from the cache without calling the loader.
	cfg, err = c.Get("a")
	fmt.Println(cfg.Value, err)

	// Loader error: returned to the caller and not cached.
	_, err = c.Get("b")
	fmt.Println(errors.Is(err, errNotFound))

	var st cache.Stats
	c.Stats(&st)
	fmt.Printf("hits=%d misses=%d loads=%d loadErrors=%d\n",
		st.HitCount, st.MissCount, st.LoadSuccessCount, st.LoadErrorCount)

	// Output:
	// loading a
	// alpha <nil>
	// alpha <nil>
	// loading b
	// true
	// hits=1 misses=2 loads=1 loadErrors=1
}
