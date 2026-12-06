// Package memredis is an in-memory redis.Store for unit tests: the cache
// and idem helpers run against it exactly as against Redis, keys expire
// after their TTL, and the clock can be moved forward.
//
//	store := memredis.New()
//	v, err := cache.GetOrLoad(ctx, store, "k", time.Minute, load)
//	store.Advance(2 * time.Minute) // the entry has expired
package memredis

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/plug/redis"
)

type entry struct {
	value   []byte
	expires time.Time // zero: never
}

// Store holds keys in memory. It is safe for concurrent use.
type Store struct {
	mu     sync.Mutex
	data   map[string]entry
	now    time.Time
	frozen bool
}

var _ redis.Store = (*Store)(nil)

// New returns an empty store using the real clock until Advance is called.
func New() *Store { return &Store{data: map[string]entry{}} }

// Advance moves the store's clock forward by d (and freezes it), expiring
// keys whose TTL has passed.
func (s *Store) Advance(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.frozen {
		s.now, s.frozen = time.Now(), true
	}
	s.now = s.now.Add(d)
}

func (s *Store) clock() time.Time {
	if s.frozen {
		return s.now
	}
	return time.Now()
}

func (s *Store) live(key string) (entry, bool) {
	e, ok := s.data[key]
	if ok && !e.expires.IsZero() && !s.clock().Before(e.expires) {
		delete(s.data, key)
		return entry{}, false
	}
	return e, ok
}

func (s *Store) expiry(ttl time.Duration) time.Time {
	if ttl <= 0 {
		return time.Time{}
	}
	return s.clock().Add(ttl)
}

// Get returns the value of key, or an errs.KindNotFound error.
func (s *Store) Get(_ context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.live(key)
	if !ok {
		return nil, errs.NotFound("key %s not found", key)
	}
	return slices.Clone(e.value), nil
}

// Set stores value under key; ttl 0 means no expiry.
func (s *Store) Set(_ context.Context, key string, value []byte, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = entry{value: slices.Clone(value), expires: s.expiry(ttl)}
	return nil
}

// SetNX stores value only if key doesn't exist, and reports whether it did.
func (s *Store) SetNX(_ context.Context, key string, value []byte, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.live(key); ok {
		return false, nil
	}
	s.data[key] = entry{value: slices.Clone(value), expires: s.expiry(ttl)}
	return true, nil
}

// Delete removes keys; missing keys are ignored.
func (s *Store) Delete(_ context.Context, keys ...string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, k := range keys {
		delete(s.data, k)
	}
	return nil
}

// Keys returns the live keys, sorted, for assertions.
func (s *Store) Keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for k := range s.data {
		if _, ok := s.live(k); ok {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}
