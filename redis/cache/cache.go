// Package cache stores typed values in Redis (or any redis.Store) as JSON:
//
//	bal, err := cache.GetOrLoad(ctx, rdb, "balance:"+id, time.Minute, func(ctx context.Context) (Balance, error) {
//		return ledger.Balance(ctx, id)
//	})
//
// GetOrLoad is cache-aside: on a miss it calls the loader once per key per
// process even under concurrent requests (singleflight), stores the result
// and returns it. If the cache is down it logs a warning and loads from the
// origin, so a Redis outage slows a service down instead of failing it.
// Loader errors are returned and not cached.
package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/log"
	"github.com/gokoda/plug/redis"
)

// Get returns the value cached under key, or an errs.KindNotFound error on
// a miss. A cached value that no longer decodes into T (after a type
// change) counts as a miss and is removed.
func Get[T any](ctx context.Context, s redis.Store, key string) (T, error) {
	var v T
	b, err := s.Get(ctx, key)
	if err != nil {
		return v, err
	}
	if err := json.Unmarshal(b, &v); err != nil {
		_ = s.Delete(ctx, key)
		return v, errs.NotFound("cached %s no longer decodes; treating it as a miss", key)
	}
	return v, nil
}

// Set caches v under key for ttl (0: no expiry).
func Set(ctx context.Context, s redis.Store, key string, v any, ttl time.Duration) error {
	b, err := json.Marshal(v)
	if err != nil {
		return errs.Wrap(err, errs.KindInvalid, "cannot encode the value for %s", key)
	}
	return s.Set(ctx, key, b, ttl)
}

// Delete removes cached keys, for invalidation after a write.
func Delete(ctx context.Context, s redis.Store, keys ...string) error {
	return s.Delete(ctx, keys...)
}

// GetOrLoad returns the cached value of key, or calls load, caches its
// result for ttl and returns it.
func GetOrLoad[T any](ctx context.Context, s redis.Store, key string, ttl time.Duration, load func(ctx context.Context) (T, error)) (T, error) {
	v, err := Get[T](ctx, s, key)
	switch {
	case err == nil:
		return v, nil
	case !errs.Is(err, errs.KindNotFound):
		log.Warn(ctx, "cache read failed; loading from the origin", "key", key, "err", err)
	}
	// Concurrent callers share the first one's load (and its context).
	res, err, _ := flights.do(fmt.Sprintf("%p|%s", s, key), func() (any, error) {
		v, err := load(ctx)
		if err != nil {
			return v, err
		}
		if err := Set(ctx, s, key, v, ttl); err != nil {
			log.Warn(ctx, "cache write failed", "key", key, "err", err)
		}
		return v, nil
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return res.(T), nil
}

// flights de-duplicates concurrent loads of the same key in this process.
var flights group

type call struct {
	wg  sync.WaitGroup
	val any
	err error
}

type group struct {
	mu sync.Mutex
	m  map[string]*call
}

// do runs fn once for concurrent callers with the same key; shared reports
// whether the result was shared.
func (g *group) do(key string, fn func() (any, error)) (v any, err error, shared bool) {
	g.mu.Lock()
	if g.m == nil {
		g.m = map[string]*call{}
	}
	if c, ok := g.m[key]; ok {
		g.mu.Unlock()
		c.wg.Wait()
		return c.val, c.err, true
	}
	c := &call{}
	c.wg.Add(1)
	g.m[key] = c
	g.mu.Unlock()

	defer func() {
		g.mu.Lock()
		delete(g.m, key)
		g.mu.Unlock()
		c.wg.Done()
	}()
	c.val, c.err = fn()
	return c.val, c.err, false
}
