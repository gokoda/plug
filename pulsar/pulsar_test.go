package pulsar

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	ap "github.com/apache/pulsar-client-go/pulsar"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/event"
	"github.com/gokoda/core/meta"
)

var (
	_ app.Component   = (*Client)(nil)
	_ app.Component   = (*Producer[int])(nil)
	_ app.Component   = (*Consumer[int])(nil)
	_ app.Component   = (*Publisher)(nil)
	_ event.Publisher = (*Publisher)(nil)
)

var quiet = WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

type payslip struct {
	Employee string `json:"employee"`
	Net      int64  `json:"net"`
}

func TestCodecs(t *testing.T) {
	j := JSON[payslip]()
	b, err := j.Encode(payslip{"emp_1", 500})
	if err != nil || string(b) != `{"employee":"emp_1","net":500}` {
		t.Fatalf("JSON encode = %s, %v", b, err)
	}
	if v, err := j.Decode(b); err != nil || v.Net != 500 {
		t.Errorf("JSON decode = %+v, %v", v, err)
	}
	if _, err := j.Decode([]byte("{oops")); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("bad JSON should be invalid: %v", err)
	}

	p := Proto[*wrapperspb.StringValue]()
	pb, err := p.Encode(wrapperspb.String("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if v, err := p.Decode(pb); err != nil || v.GetValue() != "hello" {
		t.Errorf("Proto decode = %v, %v", v, err)
	}
	if _, err := p.Decode([]byte{0xff, 0xff, 0xff}); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("bad proto should be invalid: %v", err)
	}

	if b, _ := Raw().Encode([]byte("x")); string(b) != "x" {
		t.Error("Raw")
	}
	if s, _ := String().Decode([]byte("y")); s != "y" {
		t.Error("String")
	}
}

func TestConsumerConfig(t *testing.T) {
	c, err := ConsumerConfig{Topic: "payslips", Subscription: "mailer"}.withDefaults()
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Topics) != 1 || c.Concurrency != 1 || c.MaxRedeliveries != 10 || c.DeadLetterTopic != "payslips-mailer-DLQ" ||
		c.NackMinDelay != time.Second || c.NackMaxDelay != time.Minute {
		t.Errorf("defaults = %+v", c)
	}
	if typ, _ := c.subscriptionType(); typ != ap.KeyShared {
		t.Errorf("default mode = %v", typ)
	}
	for mode, want := range map[string]ap.SubscriptionType{"shared": ap.Shared, "failover": ap.Failover, "exclusive": ap.Exclusive} {
		if typ, err := (ConsumerConfig{Mode: mode}).subscriptionType(); err != nil || typ != want {
			t.Errorf("mode %s = %v, %v", mode, typ, err)
		}
	}
	if _, err := (ConsumerConfig{Mode: "fanout"}).subscriptionType(); err == nil {
		t.Error("unknown mode should fail")
	}
	if _, err := (ConsumerConfig{Subscription: "s"}).withDefaults(); err == nil {
		t.Error("missing topic should fail")
	}
	pc, err := ConsumerConfig{TopicsPattern: "persistent://public/default/payroll-.*", Subscription: "audit"}.withDefaults()
	if err != nil || pc.DeadLetterTopic != "persistent://public/default/audit-DLQ" {
		t.Errorf("pattern config = %+v, %v", pc, err)
	}
	if _, err := (ConsumerConfig{Topic: "t", TopicsPattern: "x.*", Subscription: "s"}).withDefaults(); err == nil {
		t.Error("topics and a pattern together should fail")
	}
	if _, err := (ConsumerConfig{Topic: "t"}).withDefaults(); err == nil {
		t.Error("missing subscription should fail")
	}
	cs := NewConsumer(&Client{}, ConsumerConfig{Topic: "t"}, func(context.Context, Message[int]) error { return nil })
	if err := cs.Start(context.Background()); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("Start should report the config error: %v", err)
	}
	if err := cs.Stop(context.Background()); err != nil {
		t.Error("Stop of a consumer that never started should be a no-op")
	}
}

func TestNackBackoff(t *testing.T) {
	b := nackBackoff{time.Second, 10 * time.Second}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 10 * time.Second, 10 * time.Second}
	for i, w := range want {
		if got := b.Next(uint32(i)); got != w {
			t.Errorf("Next(%d) = %v, want %v", i, got, w)
		}
	}
	if b.Next(1<<30) != 10*time.Second {
		t.Error("huge redelivery counts must stay capped")
	}
}

func TestToEventAndProperties(t *testing.T) {
	at := time.Now()
	m := Message[[]byte]{ID: "1:2:3", Key: "run_1", Topic: "persistent://public/default/payroll", EventTime: at, Value: []byte(`{}`),
		Properties: map[string]string{PropEventID: "evt_1", PropEventName: "payrun.approved", "tenant": "acme"}}
	e := ToEvent(m)
	if e.ID != "evt_1" || e.Name != "payrun.approved" || e.Key != "run_1" || !e.Time.Equal(at) || e.Headers["tenant"] != "acme" || len(e.Headers) != 1 {
		t.Errorf("event = %+v", e)
	}
	bare := ToEvent(Message[[]byte]{ID: "9:9", Topic: "t"})
	if bare.ID != "9:9" || bare.Name != "t" || bare.Headers != nil {
		t.Errorf("foreign message = %+v", bare)
	}

	ctx := meta.WithRequestID(context.Background(), "req_1")
	props := outProperties(ctx, map[string]string{"a": "b"})
	if props[PropRequestID] != "req_1" || props["a"] != "b" {
		t.Errorf("props = %v", props)
	}
	if outProperties(ctx, map[string]string{PropRequestID: "req_mine"})[PropRequestID] != "req_mine" {
		t.Error("an explicit request id must win")
	}
	if len(outProperties(context.Background(), nil)) != 0 {
		t.Error("no request id, no properties")
	}
	if baseTopic("persistent://p/d/payslips-partition-3") != "persistent://p/d/payslips" || baseTopic("payslips") != "payslips" {
		t.Error("baseTopic")
	}
}

func TestUnreachableBroker(t *testing.T) {
	c, err := Open(context.Background(), Config{URL: "pulsar://127.0.0.1:1", ConnectionTimeout: 200 * time.Millisecond, OperationTimeout: 500 * time.Millisecond}, quiet)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop(context.Background())
	if c.Name() != "pulsar" || c.Native() == nil || c.Start(context.Background()) != nil {
		t.Error("client component")
	}
	p := NewProducer[payslip](c, "payslips")
	if err := p.Start(context.Background()); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("producer start: %v", err)
	}
	if err := p.Send(context.Background(), "k", payslip{}); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("send: %v", err)
	}
	cs := NewConsumer(c, ConsumerConfig{Topic: "payslips", Subscription: "s"}, func(context.Context, Message[payslip]) error { return nil })
	if err := cs.Start(context.Background()); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("consumer start: %v", err)
	}
	if err := NewPublisher(c, "events").Publish(context.Background(), event.Message{Name: "x"}); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("publish: %v", err)
	}
	if _, err := Open(context.Background(), Config{URL: "http://not-pulsar"}, quiet); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("bad URL scheme: %v", err)
	}
}

func TestDefaults(t *testing.T) {
	c := Config{}.withDefaults()
	if c.URL != "pulsar://localhost:6650" || c.ConnectionTimeout != 10*time.Second || c.OperationTimeout != 30*time.Second {
		t.Errorf("defaults = %+v", c)
	}
	if NewProducer[int](nil, "t").Name() != "pulsar-producer:t" || NewPublisher(nil, "e").Name() != "pulsar-publisher:e" {
		t.Error("names")
	}
}

func TestInjectTraceKeepsExisting(t *testing.T) {
	props := map[string]string{"traceparent": "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"}
	injectTrace(context.Background(), props)
	if props["traceparent"] != "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01" {
		t.Error("an existing trace must be kept")
	}
}
