package memredis

import (
	"context"
	"testing"
	"time"

	"github.com/gokoda/core/errs"
)

func TestStore(t *testing.T) {
	s := New()
	ctx := context.Background()
	if _, err := s.Get(ctx, "k"); !errs.Is(err, errs.KindNotFound) {
		t.Fatal("missing key")
	}
	_ = s.Set(ctx, "k", []byte("v"), time.Minute)
	_ = s.Set(ctx, "forever", []byte("f"), 0)
	if b, _ := s.Get(ctx, "k"); string(b) != "v" {
		t.Error("get")
	}
	if ok, _ := s.SetNX(ctx, "k", []byte("x"), 0); ok {
		t.Error("SetNX on an existing key")
	}
	s.Advance(2 * time.Minute)
	if _, err := s.Get(ctx, "k"); !errs.Is(err, errs.KindNotFound) {
		t.Error("expired key still readable")
	}
	if ok, _ := s.SetNX(ctx, "k", []byte("x"), time.Second); !ok {
		t.Error("SetNX after expiry")
	}
	if got := s.Keys(); len(got) != 2 || got[0] != "forever" {
		t.Errorf("Keys = %v", got)
	}
	_ = s.Delete(ctx, "k", "nope")
	b, _ := s.Get(ctx, "forever")
	b[0] = 'X'
	if again, _ := s.Get(ctx, "forever"); string(again) != "f" {
		t.Error("values must be copies")
	}
}
