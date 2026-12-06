package cache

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

type balance struct {
	Account string `json:"account"`
	Minor   int64  `json:"minor"`
}

func TestGetSetDelete(t *testing.T) {
	s := memredis.New()
	ctx := context.Background()
	if _, err := Get[balance](ctx, s, "b"); !errs.Is(err, errs.KindNotFound) {
		t.Fatal("miss should be not found")
	}
	if err := Set(ctx, s, "b", balance{"acc_1", 500}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if v, err := Get[balance](ctx, s, "b"); err != nil || v.Minor != 500 {
		t.Errorf("Get = %+v, %v", v, err)
	}
	_ = Delete(ctx, s, "b")
	if _, err := Get[balance](ctx, s, "b"); !errs.Is(err, errs.KindNotFound) {
		t.Error("Delete")
	}
	if err := Set(ctx, s, "bad", make(chan int), 0); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("unencodable: %v", err)
	}
}

func TestUndecodableIsAMiss(t *testing.T) {
	s := memredis.New()
	ctx := context.Background()
	_ = s.Set(ctx, "b", []byte(`"a string, not a balance"`), 0)
	if _, err := Get[balance](ctx, s, "b"); !errs.Is(err, errs.KindNotFound) {
		t.Fatalf("err = %v", err)
	}
	if len(s.Keys()) != 0 {
		t.Error("the stale entry should be removed")
	}
}

func TestGetOrLoad(t *testing.T) {
	s := memredis.New()
	ctx := context.Background()
	var loads atomic.Int32
	load := func(context.Context) (balance, error) {
		loads.Add(1)
		time.Sleep(20 * time.Millisecond)
		return balance{"acc_1", 700}, nil
	}

	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			if v, err := GetOrLoad(ctx, s, "b", time.Minute, load); err != nil || v.Minor != 700 {
				t.Errorf("GetOrLoad = %+v, %v", v, err)
			}
		})
	}
	wg.Wait()
	if loads.Load() != 1 {
		t.Errorf("loads = %d; concurrent misses should share one load", loads.Load())
	}
	_, _ = GetOrLoad(ctx, s, "b", time.Minute, load)
	if loads.Load() != 1 {
		t.Error("a hit must not load")
	}
	s.Advance(2 * time.Minute)
	_, _ = GetOrLoad(ctx, s, "b", time.Minute, load)
	if loads.Load() != 2 {
		t.Error("an expired entry must reload")
	}

	boom := errors.New("ledger down")
	if _, err := GetOrLoad(ctx, s, "x", time.Minute, func(context.Context) (balance, error) { return balance{}, boom }); err != boom {
		t.Errorf("loader error = %v", err)
	}
	if _, err := Get[balance](ctx, s, "x"); !errs.Is(err, errs.KindNotFound) {
		t.Error("errors must not be cached")
	}
}

// broken fails every call, like Redis being down.
type broken struct{}

func (broken) Get(context.Context, string) ([]byte, error) { return nil, errs.Unavailable("down") }
func (broken) Set(context.Context, string, []byte, time.Duration) error {
	return errs.Unavailable("down")
}
func (broken) SetNX(context.Context, string, []byte, time.Duration) (bool, error) {
	return false, errs.Unavailable("down")
}
func (broken) Delete(context.Context, ...string) error { return errs.Unavailable("down") }

func TestCacheOutageFallsBackToOrigin(t *testing.T) {
	v, err := GetOrLoad(context.Background(), broken{}, "b", time.Minute, func(context.Context) (balance, error) {
		return balance{"acc_1", 1}, nil
	})
	if err != nil || v.Minor != 1 {
		t.Errorf("outage = %+v, %v", v, err)
	}
}
