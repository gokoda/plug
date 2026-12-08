//go:build integration

package nats

import (
	"context"
	"testing"
	"time"

	"github.com/gokoda/core/ddd"
	"github.com/gokoda/core/event"
	"github.com/gokoda/core/gokoda"
	"github.com/gokoda/plug/events"
)

type moduleEvent struct {
	Text string `json:"text"`
}

func (moduleEvent) EventName() string { return "module.tested" }

// recorder is a use case the handlers depend on; it is built automatically.
type recorder struct{ got chan string }

func (r *recorder) record(s string) { r.got <- s }

type moduleHandlers struct {
	Recorder *recorder
}

func (h *moduleHandlers) Register(m *event.Mux) {
	event.Handle(m, func(_ context.Context, e moduleEvent) error {
		h.Recorder.record(e.Text)
		return nil
	})
}

type sender struct {
	Events  event.Publisher
	Encoder event.Encoder
	ready   chan struct{}
}

func (s *sender) Name() string                { return "sender" }
func (s *sender) Start(context.Context) error { close(s.ready); return nil }
func (s *sender) Stop(context.Context) error  { return nil }

// A service configured only by NATS_URL, with plug/events routing: the
// publisher has no default topic, and the consumer decodes with the catalog.
func TestIntegrationModule(t *testing.T) { testModule(t, false) }

// The same with a broadcast consumer, as a BFF's cache invalidation uses.
func TestIntegrationModuleBroadcast(t *testing.T) { testModule(t, true) }

func testModule(t *testing.T, broadcast bool) {
	t.Setenv("NATS_URL", natsURL)
	t.Setenv("LOG_LEVEL", "warn")
	tp := "persistent://acme/module/" + topic("events")
	rec := &recorder{got: make(chan string, 1)}
	snd := &sender{ready: make(chan struct{})}
	svc := gokoda.New("payroll").
		Modules(
			events.Module(events.Topic(tp, events.JSON(), moduleEvent{})),
			Module(
				WithPublisher(""),
				WithEventConsumer(ConsumerConfig{Topic: tp, Subscription: "self", Broadcast: broadcast}, &moduleHandlers{}),
			),
		).
		Bind(func(b *gokoda.Binder) {
			gokoda.Supply(b, rec)
			b.Use(snd)
		})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- svc.Run(ctx) }()
	select {
	case <-snd.ready:
	case err := <-done:
		t.Fatalf("service stopped: %v", err)
	case <-time.After(time.Minute):
		t.Fatal("service did not start")
	}
	// One ID per run: the tests share a stream, which deduplicates by event ID.
	m, err := snd.Encoder.Encode(ddd.Envelope{ID: "evt_" + tp, Event: moduleEvent{Text: "hi"}, Name: "module.tested", AggregateID: "agg_1", OccurredAt: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if err := snd.Events.Publish(ctx, m); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-rec.got:
		if got != "hi" {
			t.Errorf("handled %q", got)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the handler never received the event")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
