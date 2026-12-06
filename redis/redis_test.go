package redis

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/health"
)

var (
	_ app.Component  = (*Client)(nil)
	_ health.Checker = (*Client)(nil)
)

var quiet = WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

func TestErrorMapping(t *testing.T) {
	if Error(nil) != nil || Error(context.Canceled) != context.Canceled {
		t.Error("pass-through")
	}
	for err, kind := range map[error]errs.Kind{
		goredis.Nil:                           errs.KindNotFound,
		goredis.ErrClosed:                     errs.KindUnavailable,
		goredis.ErrPoolTimeout:                errs.KindUnavailable,
		&net.OpError{Op: "dial", Err: io.EOF}: errs.KindUnavailable,
		errors.New("WRONGTYPE Operation"):     errs.KindUnknown,
	} {
		if got := errs.KindOf(Error(err)); got != kind {
			t.Errorf("Error(%v) kind = %v, want %v", err, got, kind)
		}
	}
}

func TestUnreachableServer(t *testing.T) {
	c, err := Open(context.Background(), Config{Addrs: []string{"127.0.0.1:1"}, DialTimeout: 200 * time.Millisecond}, quiet, WithName("cache"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop(context.Background())
	if c.Name() != "cache" || c.Native() == nil {
		t.Error("name/native")
	}
	if err := c.Start(context.Background()); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("Start = %v (%v)", err, errs.KindOf(err))
	}
	if _, err := c.Get(context.Background(), "k"); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("Get = %v", err)
	}
}

func TestDefaults(t *testing.T) {
	c := Config{}.withDefaults()
	if len(c.Addrs) != 1 || c.Addrs[0] != "localhost:6379" || c.DialTimeout != 5*time.Second || c.ReadTimeout != 3*time.Second {
		t.Errorf("defaults = %+v", c)
	}
	rc, _ := Open(context.Background(), Config{KeyPrefix: "payrun:"}, quiet)
	defer rc.Stop(context.Background())
	if rc.Key("x") != "payrun:x" {
		t.Error("Key")
	}
	if err := rc.Delete(context.Background()); err != nil {
		t.Error("Delete of nothing")
	}
}
