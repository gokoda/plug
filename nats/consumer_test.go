package nats

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
)

var _ app.Component = (*Consumer[int])(nil)

func TestBackoff(t *testing.T) {
	for r, want := range map[int]time.Duration{0: time.Second, 1: 2 * time.Second, 3: 8 * time.Second, 6: time.Minute, 1000: time.Minute} {
		if got := backoff(time.Second, time.Minute, r); got != want {
			t.Errorf("backoff after %d = %v, want %v", r, got, want)
		}
	}
}

func TestDecide(t *testing.T) {
	boom := errors.New("boom")
	for _, tc := range []struct {
		err          error
		redeliveries int
		want         outcome
	}{
		{nil, 0, ack},
		{nil, 99, ack},
		{boom, 0, redeliver},
		{boom, 9, redeliver},
		{boom, 10, deadLetter},
		{errs.Invalid("bad"), 0, deadLetter},
		{errs.Wrap(boom, errs.KindInvalid, "cannot decode"), 0, deadLetter},
	} {
		if got := decide(tc.err, tc.redeliveries, 10); got != tc.want {
			t.Errorf("decide(%v, %d) = %v, want %v", tc.err, tc.redeliveries, got, tc.want)
		}
	}
}

func TestCallTurnsDecodeErrorsAndPanicsIntoErrors(t *testing.T) {
	cs := NewConsumer(nil, ConsumerConfig{Topic: "payslips", Subscription: "mailer"}, func(_ context.Context, m Message[payslip]) error {
		if m.Value.Net < 0 {
			panic("negative")
		}
		return nil
	})
	ctx := context.Background()
	if err := cs.call(ctx, []byte("{oops"), Message[payslip]{}); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("undecodable payload: %v, want invalid", err)
	}
	if err := cs.call(ctx, []byte(`{"net":-1}`), Message[payslip]{}); err == nil || errs.Is(err, errs.KindInvalid) || !strings.Contains(err.Error(), "panicked") {
		t.Errorf("panic: %v, want a retryable error", err)
	}
	if err := cs.call(ctx, []byte(`{"net":1}`), Message[payslip]{}); err != nil {
		t.Errorf("good message: %v", err)
	}
}

func TestConsumerConfig(t *testing.T) {
	cfg, err := ConsumerConfig{Topic: "persistent://acme/payroll/events", Subscription: "search"}.withDefaults()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Concurrency != 1 || cfg.MaxRedeliveries != 10 || cfg.NackMinDelay != time.Second || cfg.NackMaxDelay != time.Minute ||
		cfg.DeadLetterTopic != "persistent://acme/payroll/events-search-DLQ" || len(cfg.Topics) != 1 {
		t.Errorf("defaults = %+v", cfg)
	}
	for name, bad := range map[string]ConsumerConfig{
		"no topic":            {Subscription: "s"},
		"no subscription":     {Topic: "t"},
		"dotted subscription": {Topic: "t", Subscription: "a.b"},
	} {
		if _, err := bad.withDefaults(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	bc, err := ConsumerConfig{Topic: "t", Subscription: "cache", Broadcast: true}.withDefaults()
	if err != nil {
		t.Fatal(err)
	}
	if bc.InactiveThreshold != time.Minute || bc.Concurrency != 1 || bc.DeadLetterTopic != "" {
		t.Errorf("broadcast defaults = %+v", bc)
	}
	if _, err := (ConsumerConfig{Topic: "t", Broadcast: true}).withDefaults(); err == nil {
		t.Error("broadcast without a subscription: accepted")
	}
	r, _ := routeOf("persistent://acme/payroll/events")
	if got := durableName("search", r, 3); got != "search_events_3" {
		t.Errorf("durableName = %q", got)
	}
}
