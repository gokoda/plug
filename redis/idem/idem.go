// Package idem makes operations idempotent with a key in Redis (or any
// redis.Store), for handlers that receive an Idempotency-Key:
//
//	tr, err := idem.Do(ctx, rdb, "transfer:"+r.Header.Get("Idempotency-Key"), 24*time.Hour,
//		func(ctx context.Context) (Transfer, error) { return transfers.Create(ctx, req) })
//
// The first request with a key runs the function and stores its result
// for ttl; retries get that result back without running it again. A retry
// that arrives while the first is still running gets an errs.KindConflict
// error with code "idempotency_in_progress" (HTTP 409), so the client can
// retry shortly. If the function fails, the key is released and the next
// request runs it again.
//
// The lock is advisory and expires with ttl: pick a ttl longer than the
// function can take. For exactly-once effects in a database, pair the key
// with a unique constraint.
package idem

import (
	"context"
	"encoding/json"
	"time"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/plug/redis"
)

// Claim takes key for ttl if nobody holds it (SET NX), and reports whether
// this caller got it. Use it to process a message or job once.
func Claim(ctx context.Context, s redis.Store, key string, ttl time.Duration) (bool, error) {
	return s.SetNX(ctx, key, []byte(`{"state":"claimed"}`), ttl)
}

type record struct {
	State string          `json:"state"` // "pending" or "done"
	Value json.RawMessage `json:"value,omitempty"`
}

// Do runs fn once per key and replays its stored result to repeats.
func Do[T any](ctx context.Context, s redis.Store, key string, ttl time.Duration, fn func(ctx context.Context) (T, error)) (T, error) {
	var zero T
	pending, _ := json.Marshal(record{State: "pending"})
	won, err := s.SetNX(ctx, key, pending, ttl)
	if err != nil {
		return zero, err
	}
	if !won {
		return replay[T](ctx, s, key)
	}
	v, err := fn(ctx)
	if err != nil {
		_ = s.Delete(context.WithoutCancel(ctx), key)
		return v, err
	}
	val, err := json.Marshal(v)
	if err != nil {
		_ = s.Delete(context.WithoutCancel(ctx), key)
		return v, errs.Wrap(err, errs.KindUnknown, "cannot store the result for %s", key)
	}
	done, _ := json.Marshal(record{State: "done", Value: val})
	// If storing the result fails, still succeed: the work is done, and an
	// error would make the client run it again. Repeats will then see the
	// pending marker until it expires.
	_ = s.Set(context.WithoutCancel(ctx), key, done, ttl)
	return v, nil
}

func replay[T any](ctx context.Context, s redis.Store, key string) (T, error) {
	var zero T
	b, err := s.Get(ctx, key)
	if errs.Is(err, errs.KindNotFound) {
		// The holder failed and released the key between our calls.
		return zero, errs.Conflict("request %s was just released; retry it", key).WithCode("idempotency_in_progress")
	}
	if err != nil {
		return zero, err
	}
	var r record
	if err := json.Unmarshal(b, &r); err != nil || r.State != "done" {
		return zero, errs.Conflict("request %s is already being processed", key).WithCode("idempotency_in_progress")
	}
	var v T
	if err := json.Unmarshal(r.Value, &v); err != nil {
		return zero, errs.Wrap(err, errs.KindUnknown, "stored result for %s does not decode", key)
	}
	return v, nil
}
