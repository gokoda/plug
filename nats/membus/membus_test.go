package membus

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/event"
	"github.com/gokoda/core/meta"
	"github.com/gokoda/plug/nats"
)

type payslip struct {
	Employee string `json:"employee"`
	Net      int64  `json:"net"`
}

// sender is what a service would depend on; both producers satisfy it.
type sender[T any] interface {
	Send(ctx context.Context, key string, v T) error
}

var (
	_ sender[payslip] = (*Producer[payslip])(nil)
	_ sender[payslip] = (*nats.Producer[payslip])(nil)
	_ event.Publisher = publisher{}
)

func TestDeliveryAndAck(t *testing.T) {
	bus := New()
	var got []nats.Message[payslip]
	Subscribe(bus, "payslips", "mailer", func(ctx context.Context, m nats.Message[payslip]) error {
		if meta.RequestID(ctx) != "req_1" {
			t.Errorf("request id not propagated: %q", meta.RequestID(ctx))
		}
		got = append(got, m)
		return nil
	})
	p := NewProducer[payslip](bus, "payslips")
	ctx := meta.WithRequestID(context.Background(), "req_1")
	if err := p.Send(ctx, "emp_1", payslip{"emp_1", 500}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Value.Net != 500 || got[0].Key != "emp_1" || got[0].Topic != "payslips" || got[0].ID == "" || got[0].EventTime.IsZero() {
		t.Fatalf("delivered %+v", got)
	}
	sent := bus.Messages("payslips")
	if len(sent) != 1 || string(sent[0].Value) != `{"employee":"emp_1","net":500}` || sent[0].Properties[nats.PropRequestID] != "req_1" {
		t.Errorf("recorded %+v", sent)
	}
	if len(bus.DeadLetters("payslips")) != 0 {
		t.Error("nothing should be dead")
	}
}

func TestRedeliveryAndDeadLetters(t *testing.T) {
	bus := New()
	attempts := map[string]int{}
	Subscribe(bus, "payslips", "mailer", func(ctx context.Context, m nats.Message[payslip]) error {
		attempts[m.Key]++
		switch m.Key {
		case "flaky":
			if m.Redeliveries < 2 {
				return errors.New("smtp timeout")
			}
		case "broken":
			return errors.New("always fails")
		case "invalid":
			return errs.Invalid("employee has no email")
		case "panic":
			panic("nil map")
		}
		return nil
	})
	p := NewProducer[payslip](bus, "payslips")
	ctx := context.Background()
	for _, k := range []string{"flaky", "broken", "invalid", "panic"} {
		_ = p.Send(ctx, k, payslip{Employee: k})
	}
	if attempts["flaky"] != 3 || attempts["broken"] != 4 || attempts["invalid"] != 1 || attempts["panic"] != 4 {
		t.Errorf("attempts = %v", attempts)
	}
	dead := bus.DeadLetters("payslips")
	var keys []string
	for _, d := range dead {
		keys = append(keys, d.Key+":"+d.Properties[nats.PropDeadReason])
	}
	joined := strings.Join(keys, " | ")
	if len(dead) != 3 || !strings.Contains(joined, "broken:always fails") || !strings.Contains(joined, "invalid:employee has no email") ||
		!strings.Contains(joined, "panic:handler panicked: nil map") {
		t.Errorf("dead letters = %s", joined)
	}
}

func TestUndecodablePayloadIsDeadLettered(t *testing.T) {
	bus := New()
	called := false
	Subscribe(bus, "payslips", "mailer", func(context.Context, nats.Message[payslip]) error { called = true; return nil })
	NewProducer(bus, "payslips", nats.String()).Send(context.Background(), "k", "not json")
	if called || len(bus.DeadLetters("payslips")) != 1 {
		t.Errorf("called = %v, dead = %d", called, len(bus.DeadLetters("payslips")))
	}
}

func TestEachSubscriptionGetsEveryMessage(t *testing.T) {
	bus := New()
	var a, b int
	Subscribe(bus, "t", "a", func(context.Context, nats.Message[int]) error { a++; return nil })
	Subscribe(bus, "t", "b", func(context.Context, nats.Message[int]) error { b++; return nil })
	Subscribe(bus, "other", "c", func(context.Context, nats.Message[int]) error { t.Error("wrong topic"); return nil })
	p := NewProducer[int](bus, "t")
	_ = p.Send(context.Background(), "", 1)
	_ = p.SendMessage(context.Background(), nats.Message[int]{Value: 2, Properties: map[string]string{"x": "y"}})
	if a != 2 || b != 2 || bus.Messages("t")[1].Properties["x"] != "y" {
		t.Errorf("a=%d b=%d", a, b)
	}
	bad := NewProducer[chan int](bus, "t")
	if err := bad.Send(context.Background(), "", make(chan int)); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("encode error: %v", err)
	}
}

type approved struct {
	By string `json:"by"`
}

func (approved) EventName() string { return "payrun.approved" }

func TestEventsThroughTheBus(t *testing.T) {
	bus := New()
	mux := event.NewMux()
	var by []string
	event.Handle(mux, func(ctx context.Context, e approved) error {
		m, _ := event.MessageFrom(ctx)
		by = append(by, e.By+"@"+m.Key+"#"+m.ID)
		return nil
	})
	SubscribeEvents(bus, "payroll-events", "notifier", mux)

	pub := bus.Publisher("payroll-events")
	err := pub.Publish(context.Background(),
		event.Message{ID: "evt_1", Name: "payrun.approved", Key: "run_1", Data: []byte(`{"by":"ada"}`)},
		event.Message{ID: "evt_2", Name: "payrun.approved", Key: "run_1", Data: []byte(`{oops`)},
		event.Message{ID: "evt_3", Name: "payrun.unknown", Key: "run_1", Data: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(by, ",") != "ada@run_1#evt_1" {
		t.Errorf("handled = %v", by)
	}
	dead := bus.DeadLetters("payroll-events")
	if len(dead) != 1 || dead[0].Properties[nats.PropEventID] != "evt_2" {
		t.Errorf("an undecodable event should be dead-lettered, an unhandled one acked: %+v", dead)
	}
}

func TestBroadcastDropsFailures(t *testing.T) {
	bus := New()
	attempts := map[string]int{}
	var other int
	SubscribeBroadcast(bus, "t", "cache", func(_ context.Context, m nats.Message[payslip]) error {
		attempts[m.Key]++
		switch m.Key {
		case "fails":
			return errors.New("boom")
		case "invalid":
			return errs.Invalid("bad")
		case "panics":
			panic("boom")
		}
		return nil
	})
	SubscribeBroadcast(bus, "t", "cache", func(context.Context, nats.Message[payslip]) error { other++; return nil })
	p := NewProducer[payslip](bus, "t")
	ctx := context.Background()
	for _, k := range []string{"fails", "invalid", "panics", "ok"} {
		_ = p.Send(ctx, k, payslip{Employee: k})
	}
	_ = NewProducer(bus, "t", nats.String()).Send(ctx, "undecodable", "{oops")
	if attempts["fails"] != 1 || attempts["invalid"] != 1 || attempts["panics"] != 1 || attempts["ok"] != 1 || attempts["undecodable"] != 0 {
		t.Errorf("attempts = %v; broadcast messages are never redelivered", attempts)
	}
	if other != 4 {
		t.Errorf("the second subscriber with the same name got %d messages, want 4", other)
	}
	if dead := bus.DeadLetters("t"); len(dead) != 0 {
		t.Errorf("dead letters = %v; broadcast failures are dropped", dead)
	}
}

func TestBroadcastEvents(t *testing.T) {
	bus := New()
	var got []string
	for _, replica := range []string{"a", "b"} {
		mux := event.NewMux()
		event.Handle(mux, func(_ context.Context, e approved) error { got = append(got, replica+":"+e.By); return nil })
		SubscribeEventsBroadcast(bus, "auth-events", "cache", mux)
	}
	err := bus.Publisher("auth-events").Publish(context.Background(),
		event.Message{ID: "evt_1", Name: "payrun.approved", Data: []byte(`{oops`)},
		event.Message{ID: "evt_2", Name: "payrun.approved", Data: []byte(`{"by":"ada"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "a:ada,b:ada" || len(bus.DeadLetters("auth-events")) != 0 {
		t.Errorf("handled %v, dead %d", got, len(bus.DeadLetters("auth-events")))
	}
}
