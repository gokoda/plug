package idem

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/plug/redis/memredis"
)

type transfer struct {
	ID string `json:"id"`
}

func TestDoRunsOnceAndReplays(t *testing.T) {
	s := memredis.New()
	ctx := context.Background()
	var runs atomic.Int32
	fn := func(context.Context) (transfer, error) {
		runs.Add(1)
		return transfer{ID: "tr_1"}, nil
	}
	first, err := Do(ctx, s, "k1", time.Hour, fn)
	if err != nil || first.ID != "tr_1" {
		t.Fatal(first, err)
	}
	again, err := Do(ctx, s, "k1", time.Hour, fn)
	if err != nil || again.ID != "tr_1" || runs.Load() != 1 {
		t.Errorf("replay = %+v, %v after %d runs", again, err, runs.Load())
	}
	s.Advance(2 * time.Hour)
	_, _ = Do(ctx, s, "k1", time.Hour, fn)
	if runs.Load() != 2 {
		t.Error("after the TTL the key is free again")
	}
}

func TestDoInProgressAndFailure(t *testing.T) {
	s := memredis.New()
	ctx := context.Background()
	release := make(chan struct{})
	started := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		_, _ = Do(ctx, s, "k", time.Hour, func(context.Context) (transfer, error) {
			close(started)
			<-release
			return transfer{ID: "tr"}, nil
		})
	})
	<-started
	_, err := Do(ctx, s, "k", time.Hour, func(context.Context) (transfer, error) { t.Error("must not run"); return transfer{}, nil })
	if !errs.Is(err, errs.KindConflict) || errs.Code(err) != "idempotency_in_progress" {
		t.Errorf("concurrent duplicate = %v", err)
	}
	close(release)
	wg.Wait()

	boom := errors.New("bank down")
	if _, err := Do(ctx, s, "f", time.Hour, func(context.Context) (transfer, error) { return transfer{}, boom }); err != boom {
		t.Fatal(err)
	}
	v, err := Do(ctx, s, "f", time.Hour, func(context.Context) (transfer, error) { return transfer{ID: "ok"}, nil })
	if err != nil || v.ID != "ok" {
		t.Errorf("after a failure the key must be free: %+v, %v", v, err)
	}
}

func TestClaim(t *testing.T) {
	s := memredis.New()
	ctx := context.Background()
	if ok, _ := Claim(ctx, s, "msg_1", time.Minute); !ok {
		t.Error("first claim")
	}
	if ok, _ := Claim(ctx, s, "msg_1", time.Minute); ok {
		t.Error("second claim must fail")
	}
}
