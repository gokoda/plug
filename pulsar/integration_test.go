//go:build integration

package pulsar

import (
	"context"
	"errors"
	"fmt"
	"github.com/gokoda/core/ddd"
	"github.com/gokoda/core/gokoda"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/event"
	"github.com/gokoda/core/meta"
)

var brokerURL, adminURL string

func TestMain(m *testing.M) {
	ctx := context.Background()
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image: "apachepulsar/pulsar:5.0.0",
			// Pulsar 5 standalone doesn't create topics on first use; turn it on for tests.
			Cmd:          []string{"sh", "-c", "bin/apply-config-from-env.py conf/standalone.conf && exec bin/pulsar standalone"},
			ExposedPorts: []string{"6650/tcp", "8080/tcp"},
			Env: map[string]string{
				"PULSAR_MEM":                 "-Xms512m -Xmx512m -XX:MaxDirectMemorySize=256m",
				"allowAutoTopicCreation":     "true",
				"allowAutoTopicCreationType": "non-partitioned",
			},
			WaitingFor: wait.ForHTTP("/admin/v2/namespaces/public/default").WithPort("8080/tcp").
				WithStatusCodeMatcher(func(s int) bool { return s == 200 }).
				WithStartupTimeout(3 * time.Minute),
		},
		Started: true,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "start pulsar container:", err)
		os.Exit(1)
	}
	host, _ := c.Host(ctx)
	port, _ := c.MappedPort(ctx, "6650/tcp")
	brokerURL = fmt.Sprintf("pulsar://%s:%s", host, port.Port())
	admin, _ := c.MappedPort(ctx, "8080/tcp")
	adminURL = fmt.Sprintf("http://%s:%s", host, admin.Port())
	code := m.Run()
	_ = c.Terminate(ctx)
	os.Exit(code)
}

var topicN atomic.Int64

func topic(name string) string {
	return fmt.Sprintf("persistent://public/default/%s-%d-%d", name, time.Now().UnixNano(), topicN.Add(1))
}

func client(t *testing.T) *Client {
	t.Helper()
	c, err := Open(context.Background(), Config{URL: brokerURL}, quiet)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Stop(context.Background()) })
	return c
}

type component interface {
	Start(context.Context) error
	Stop(context.Context) error
}

func run(t *testing.T, cs ...component) {
	t.Helper()
	for _, c := range cs {
		if err := c.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		for i := len(cs) - 1; i >= 0; i-- {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if err := cs[i].Stop(ctx); err != nil {
				t.Errorf("stop: %v", err)
			}
			cancel()
		}
	})
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// collector is a thread-safe list for handlers.
type collector[T any] struct {
	mu    sync.Mutex
	items []T
}

func (c *collector[T]) add(v T) { c.mu.Lock(); c.items = append(c.items, v); c.mu.Unlock() }
func (c *collector[T]) all() []T {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]T(nil), c.items...)
}

func TestIntegrationTypedRoundTrip(t *testing.T) {
	c := client(t)
	tp := topic("payslips")
	var got collector[Message[payslip]]
	var reqIDs collector[string]
	cons := NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "mailer"}, func(ctx context.Context, m Message[payslip]) error {
		got.add(m)
		reqIDs.add(meta.RequestID(ctx))
		return nil
	})
	prod := NewProducer[payslip](c, tp)
	run(t, cons, prod)

	ctx := meta.WithRequestID(context.Background(), "req_rt")
	if err := prod.SendMessage(ctx, Message[payslip]{Key: "emp_1", Value: payslip{"emp_1", 500}, Properties: map[string]string{"tenant": "acme"}}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "delivery", func() bool { return len(got.all()) == 1 })
	m := got.all()[0]
	if m.Value != (payslip{"emp_1", 500}) || m.Key != "emp_1" || m.Topic != tp || m.Properties["tenant"] != "acme" || m.ID == "" || m.EventTime.IsZero() {
		t.Errorf("message = %+v", m)
	}
	if reqIDs.all()[0] != "req_rt" {
		t.Errorf("request id = %q", reqIDs.all()[0])
	}
}

func deadLetterReader(t *testing.T, c *Client, tp string) *collector[Message[[]byte]] {
	t.Helper()
	var dead collector[Message[[]byte]]
	r := NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "inspector"}, func(_ context.Context, m Message[[]byte]) error {
		dead.add(m)
		return nil
	}, WithConsumerCodec(Raw()))
	run(t, r)
	return &dead
}

func TestIntegrationRetryThenSucceed(t *testing.T) {
	c := client(t)
	tp := topic("flaky")
	var calls atomic.Int32
	var redeliveries collector[int]
	cons := NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "s", NackMinDelay: 100 * time.Millisecond, NackMaxDelay: 400 * time.Millisecond},
		func(_ context.Context, m Message[string]) error {
			redeliveries.add(m.Redeliveries)
			if calls.Add(1) < 3 {
				return errs.Unavailable("downstream warming up")
			}
			return nil
		}, WithConsumerCodec(String()))
	prod := NewProducer(c, tp, WithCodec(String()))
	run(t, cons, prod)
	if err := prod.Send(context.Background(), "k", "hello"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "three attempts", func() bool { return calls.Load() == 3 })
	time.Sleep(time.Second)
	if calls.Load() != 3 {
		t.Errorf("acked message redelivered: %d calls", calls.Load())
	}
	if r := redeliveries.all(); r[0] != 0 || r[2] != 2 {
		t.Errorf("redelivery counts = %v", r)
	}
}

func TestIntegrationInvalidGoesStraightToDLQ(t *testing.T) {
	c := client(t)
	tp := topic("invalid")
	dlq := tp + "-dlq"
	dead := deadLetterReader(t, c, dlq)
	var calls atomic.Int32
	cons := NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "s", DeadLetterTopic: dlq}, func(_ context.Context, m Message[payslip]) error {
		calls.Add(1)
		if m.Value.Net < 0 {
			return errs.Invalid("net pay cannot be negative")
		}
		return nil
	})
	good := NewProducer[payslip](c, tp)
	junk := NewProducer(c, tp, WithCodec(String()))
	run(t, cons, good, junk)
	_ = good.Send(context.Background(), "a", payslip{"a", -5})
	_ = junk.Send(context.Background(), "b", "this is not json")
	_ = good.Send(context.Background(), "c", payslip{"c", 5})

	waitFor(t, "two dead letters", func() bool { return len(dead.all()) == 2 })
	time.Sleep(500 * time.Millisecond)
	reasons := []string{dead.all()[0].Properties[PropDeadReason], dead.all()[1].Properties[PropDeadReason]}
	joined := strings.Join(reasons, " | ")
	if !strings.Contains(joined, "net pay cannot be negative") || !strings.Contains(joined, "not valid JSON") {
		t.Errorf("reasons = %s", joined)
	}
	if calls.Load() != 2 {
		t.Errorf("handler calls = %d: the invalid message must not be retried and the junk one never reaches it", calls.Load())
	}
}

func TestIntegrationMaxRedeliveriesGoesToDLQ(t *testing.T) {
	c := client(t)
	tp := topic("broken")
	dlq := tp + "-dlq"
	dead := deadLetterReader(t, c, dlq)
	var calls atomic.Int32
	cons := NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "s", DeadLetterTopic: dlq, MaxRedeliveries: 2,
		NackMinDelay: 100 * time.Millisecond, NackMaxDelay: 200 * time.Millisecond},
		func(context.Context, Message[string]) error {
			calls.Add(1)
			return errors.New("always fails")
		}, WithConsumerCodec(String()))
	prod := NewProducer(c, tp, WithCodec(String()))
	run(t, cons, prod)
	_ = prod.Send(context.Background(), "k", "doomed")
	waitFor(t, "dead letter after retries", func() bool { return len(dead.all()) == 1 })
	if calls.Load() != 3 || string(dead.all()[0].Value) != "doomed" {
		t.Errorf("calls = %d, dead = %q", calls.Load(), dead.all()[0].Value)
	}
}

type approved struct {
	By string `json:"by"`
}

func (approved) EventName() string { return "payrun.approved" }

func TestIntegrationEventsThroughMux(t *testing.T) {
	c := client(t)
	tp := topic("payroll-events")
	mux := event.NewMux()
	var got collector[string]
	event.Handle(mux, func(ctx context.Context, e approved) error {
		m, _ := event.MessageFrom(ctx)
		got.add(e.By + "|" + m.ID + "|" + m.Key + "|" + m.Headers["tenant"])
		return nil
	})
	cons := NewEventConsumer(c, ConsumerConfig{Topic: tp, Subscription: "notifier"}, mux)
	pub := NewPublisher(c, tp)
	run(t, cons, pub)

	var p event.Publisher = pub
	err := p.Publish(context.Background(),
		event.Message{ID: "evt_1", Name: "payrun.approved", Key: "run_1", Time: time.Now(), Headers: map[string]string{"tenant": "acme"}, Data: []byte(`{"by":"ada"}`)},
		event.Message{ID: "evt_2", Name: "payrun.ignored", Key: "run_1", Time: time.Now(), Data: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "event", func() bool { return len(got.all()) == 1 })
	if got.all()[0] != "ada|evt_1|run_1|acme" {
		t.Errorf("event = %s", got.all()[0])
	}
}

func TestIntegrationPerKeyOrderWithConcurrency(t *testing.T) {
	c := client(t)
	tp := topic("ordered")
	var mu sync.Mutex
	seen := map[string][]int{}
	var total atomic.Int32
	cons := NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "s", Concurrency: 4}, func(_ context.Context, m Message[int]) error {
		time.Sleep(time.Millisecond)
		mu.Lock()
		seen[m.Key] = append(seen[m.Key], m.Value)
		mu.Unlock()
		total.Add(1)
		return nil
	})
	prod := NewProducer[int](c, tp)
	run(t, cons, prod)
	for i := range 100 {
		if err := prod.Send(context.Background(), fmt.Sprintf("emp_%d", i%5), i); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "100 messages", func() bool { return total.Load() == 100 })
	mu.Lock()
	defer mu.Unlock()
	for k, vs := range seen {
		for i := 1; i < len(vs); i++ {
			if vs[i] < vs[i-1] {
				t.Fatalf("key %s out of order: %v", k, vs)
			}
		}
	}
}

func TestIntegrationStopWaitsForInFlight(t *testing.T) {
	c := client(t)
	tp := topic("slow")
	started := make(chan struct{})
	var finished atomic.Bool
	cons := NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "s"}, func(context.Context, Message[string]) error {
		close(started)
		time.Sleep(300 * time.Millisecond)
		finished.Store(true)
		return nil
	}, WithConsumerCodec(String()))
	prod := NewProducer(c, tp, WithCodec(String()))
	if err := cons.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	run(t, prod)
	_ = prod.Send(context.Background(), "k", "x")
	<-started
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cons.Stop(ctx); err != nil || !finished.Load() {
		t.Errorf("Stop returned before the handler finished: %v, finished=%v", err, finished.Load())
	}
}

func TestIntegrationDeliverAt(t *testing.T) {
	c := client(t)
	tp := topic("delayed")
	var got collector[time.Time]
	cons := NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "s", Mode: "shared"}, func(context.Context, Message[string]) error {
		got.add(time.Now())
		return nil
	}, WithConsumerCodec(String()))
	prod := NewProducer(c, tp, WithCodec(String()))
	run(t, cons, prod)
	sent := time.Now()
	if err := prod.SendMessage(context.Background(), Message[string]{Value: "later", DeliverAt: sent.Add(3 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "delayed delivery", func() bool { return len(got.all()) == 1 })
	if d := got.all()[0].Sub(sent); d < 2500*time.Millisecond {
		t.Errorf("delivered after %v; want about 3s", d)
	}
}

func TestIntegrationTopicsPattern(t *testing.T) {
	c := client(t)
	prefix := fmt.Sprintf("pat%d", time.Now().UnixNano())
	a := NewProducer(c, "persistent://public/default/"+prefix+"-a", WithCodec(String()))
	b := NewProducer(c, "persistent://public/default/"+prefix+"-b", WithCodec(String()))
	run(t, a, b) // create both topics before subscribing
	var got collector[string]
	cons := NewConsumer(c, ConsumerConfig{TopicsPattern: "persistent://public/default/" + prefix + "-.*", Subscription: "audit"},
		func(_ context.Context, m Message[string]) error { got.add(m.Value); return nil }, WithConsumerCodec(String()))
	run(t, cons)
	_ = a.Send(context.Background(), "k", "from-a")
	_ = b.Send(context.Background(), "k", "from-b")
	waitFor(t, "both topics", func() bool { return len(got.all()) == 2 })
}

func TestIntegrationTracePropagation(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	defer otel.SetTracerProvider(noop.NewTracerProvider())

	c := client(t)
	tp2 := topic("traced")
	var handled collector[trace.SpanContext]
	cons := NewConsumer(c, ConsumerConfig{Topic: tp2, Subscription: "s"}, func(ctx context.Context, _ Message[string]) error {
		handled.add(trace.SpanContextFromContext(ctx))
		return nil
	}, WithConsumerCodec(String()))
	prod := NewProducer(c, tp2, WithCodec(String()))
	run(t, cons, prod)

	ctx, parent := tp.Tracer("t").Start(context.Background(), "request")
	_ = prod.Send(ctx, "k", "x")
	parent.End()
	waitFor(t, "traced delivery", func() bool { return len(handled.all()) == 1 })
	if handled.all()[0].TraceID() != parent.SpanContext().TraceID() {
		t.Error("the consumer should continue the producer's trace")
	}
	kinds := map[trace.SpanKind]bool{}
	for _, s := range spans.Ended() {
		kinds[s.SpanKind()] = true
	}
	if !kinds[trace.SpanKindProducer] {
		t.Error("no producer span")
	}
}

type slipV1 struct {
	Employee string `json:"employee"`
	Net      int64  `json:"net"`
}

type slipBroken struct {
	Employee int64 `json:"employee"` // a type change no reader can follow
}

func TestIntegrationSchemaRegistry(t *testing.T) {
	c := client(t)
	name := fmt.Sprintf("schema-%d", time.Now().UnixNano())
	tp := "persistent://public/default/" + name
	var got collector[slipV1]
	cons := NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "s"}, func(_ context.Context, m Message[slipV1]) error {
		got.add(m.Value)
		return nil
	}, WithConsumerCodec(JSONSchema[slipV1]()))
	prod := NewProducer(c, tp, WithCodec(JSONSchema[slipV1]()))
	run(t, prod, cons)
	if err := prod.Send(context.Background(), "k", slipV1{"emp_1", 500}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "schema'd delivery", func() bool { return len(got.all()) == 1 })

	resp, err := http.Get(adminURL + "/admin/v2/schemas/public/default/" + name + "/schema")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(body), `"type":"JSON"`) || !strings.Contains(string(body), "employee") {
		t.Fatalf("registry: %d %s", resp.StatusCode, body)
	}

	broken := NewProducer(c, tp, WithCodec(JSONSchema[slipBroken]()))
	if err := broken.Start(context.Background()); err == nil {
		_ = broken.Stop(context.Background())
		t.Error("an incompatible schema should be rejected by the broker")
	}
}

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
	Events event.Publisher
	ready  chan struct{}
}

func (s *sender) Name() string                { return "sender" }
func (s *sender) Start(context.Context) error { close(s.ready); return nil }
func (s *sender) Stop(context.Context) error  { return nil }

func TestIntegrationModule(t *testing.T) {
	t.Setenv("PULSAR_URL", brokerURL)
	t.Setenv("LOG_LEVEL", "warn")
	tp := topic("module")
	rec := &recorder{got: make(chan string, 1)}
	snd := &sender{ready: make(chan struct{})}
	svc := gokoda.New("payroll").
		Modules(Module(
			WithPublisher(tp),
			WithEventConsumer(ConsumerConfig{Topic: tp, Subscription: "self"}, &moduleHandlers{}),
		)).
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
	msgs, _ := event.Marshal(ddd.Envelope{ID: "evt_1", Event: moduleEvent{Text: "hi"}, Name: "module.tested", AggregateID: "agg_1", OccurredAt: time.Now()})
	if err := snd.Events.Publish(ctx, msgs...); err != nil {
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

// noAutoTopics makes a namespace whose broker won't create topics on first
// use, like a production cluster.
func noAutoTopics(t *testing.T) string {
	t.Helper()
	ns := fmt.Sprintf("public/manual-%d", topicN.Add(1))
	do := func(method, path, body string) {
		req, _ := http.NewRequest(method, adminURL+"/admin/v2/namespaces/"+ns+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode >= 300 {
			t.Fatalf("%s %s: %s", method, path, res.Status)
		}
	}
	do(http.MethodPut, "", "")
	do(http.MethodPost, "/autoTopicCreation", `{"allowAutoTopicCreation": false}`)
	return ns
}

func TestIntegrationCreateTopics(t *testing.T) {
	ctx := context.Background()
	ns := noAutoTopics(t)
	open := func(create bool) *Client {
		c, err := Open(ctx, Config{URL: brokerURL, AdminURL: adminURL, CreateTopics: create}, quiet)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Stop(ctx) })
		return c
	}

	off := NewPublisher(open(false), "persistent://"+ns+"/off")
	if err := off.Start(ctx); err == nil || !isTopicNotFound(err) {
		t.Fatalf("without CreateTopics: %v, want TopicNotFound", err)
	}

	c := open(true)
	tp := "persistent://" + ns + "/events"
	got := &collector[string]{}
	cons := NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "s"}, func(_ context.Context, m Message[string]) error {
		got.add(m.Value)
		return nil
	}, WithConsumerCodec(String()))
	prod := NewProducer(c, tp, WithCodec(String()))
	pub := NewPublisher(c, "persistent://"+ns+"/published")
	run(t, cons, prod, pub)
	if err := prod.Send(ctx, "k", "hello"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the message", func() bool { return len(got.all()) == 1 })
	if err := pub.Publish(ctx, event.Message{ID: "e1", Name: "x", Data: []byte("{}")}); err != nil {
		t.Fatal(err)
	}
	// The dead-letter topic was made up front.
	res, err := http.Get(adminURL + "/admin/v2/persistent/" + ns + "/events-s-DLQ/stats")
	if err != nil || res.StatusCode != 200 {
		t.Errorf("dead-letter topic: %v %v", res.Status, err)
	}

	// A missing namespace is created too.
	missing := fmt.Sprintf("persistent://public/made-%d/t", topicN.Add(1))
	if err := c.CreateTopic(ctx, missing); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateTopic(ctx, missing); err != nil {
		t.Errorf("creating an existing topic: %v", err)
	}

	// A missing tenant is an error naming the fix, unless CreateTenants.
	tenant := fmt.Sprintf("tenant-%d", topicN.Add(1))
	err = c.CreateTopic(ctx, "persistent://"+tenant+"/ns/t")
	if err == nil || !strings.Contains(err.Error(), "create the tenant "+tenant+", or set CREATE_TENANTS") {
		t.Errorf("missing tenant: %v", err)
	}
	ct, err := Open(ctx, Config{URL: brokerURL, AdminURL: adminURL, CreateTopics: true, CreateTenants: true}, quiet)
	if err != nil {
		t.Fatal(err)
	}
	defer ct.Stop(ctx)
	pt := NewPublisher(ct, "persistent://"+tenant+"/ns/events")
	run(t, pt)
	if err := pt.Publish(ctx, event.Message{ID: "e2", Name: "x", Data: []byte("{}")}); err != nil {
		t.Fatal(err)
	}

	// An admin URL that answers but isn't the admin API gets a hint.
	wrong, err := Open(ctx, Config{URL: brokerURL, AdminURL: "http://" + strings.TrimPrefix(brokerURL, "pulsar://"), CreateTopics: true}, quiet)
	if err != nil {
		t.Fatal(err)
	}
	defer wrong.Stop(ctx)
	if err := wrong.CreateTopic(ctx, "persistent://"+ns+"/hint"); err == nil || !strings.Contains(err.Error(), "Pulsar's web service, usually port 8080") {
		t.Errorf("wrong admin URL: %v", err)
	}
}
