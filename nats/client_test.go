package nats

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
)

var (
	_ app.Component = (*Client)(nil)
	_ app.Component = (*Producer[int])(nil)
)

var quiet = WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

func TestOpenChecksTheURL(t *testing.T) {
	if _, err := Open(context.Background(), Config{URL: "http://localhost:4222"}, quiet); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("http URL accepted: %v", err)
	}
	c, err := Open(context.Background(), Config{URL: "nats://a:4222, tls://b:4222"}, quiet)
	if err != nil {
		t.Fatal(err)
	}
	if c.cfg.Partitions != 8 || c.cfg.MaxReconnects != -1 || c.cfg.DuplicateWindow != 2*time.Minute || c.cfg.StreamMaxAge != 7*24*time.Hour {
		t.Errorf("defaults = %+v", c.cfg)
	}
	if err := c.Check(context.Background()); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("Check before Start = %v", err)
	}
	if err := NewProducer[int](c, "t").Start(context.Background()); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("producer before the client started: %v", err)
	}
}
