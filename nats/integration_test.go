//go:build integration

package nats

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/gokoda/core/ddd"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/event"
	"github.com/gokoda/core/meta"
	"github.com/gokoda/plug/events"
	"github.com/gokoda/plug/pg"
	"github.com/gokoda/porm"
)

var (
	natsURL string
	server  testcontainers.Container
)

// TestMain runs NATS with JetStream on a fixed host port, so the reconnect
// test can restart the server and the clients find it again.
func TestMain(m *testing.M) {
	ctx := context.Background()
	port, err := freePort()
	if err != nil {
		fmt.Fprintln(os.Stderr, "free port:", err)
		os.Exit(1)
	}
	server, err = testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "nats:latest",
			Cmd:          []string{"-js"},
			ExposedPorts: []string{"4222/tcp"},
			HostConfigModifier: func(hc *container.HostConfig) {
				hc.PortBindings = network.PortMap{
					network.MustParsePort("4222/tcp"): {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: strconv.Itoa(port)}},
				}
			},
			WaitingFor: wait.ForLog("Server is ready").WithStartupTimeout(time.Minute),
		},
		Started: true,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "start nats container:", err)
		os.Exit(1)
	}
	natsURL = fmt.Sprintf("nats://127.0.0.1:%d", port)
	code := m.Run()
	_ = server.Terminate(ctx)
	os.Exit(code)
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

var topicN atomic.Int64

// topic returns a new plain topic, so each test gets its own stream.
func topic(name string) string { return fmt.Sprintf("it-%s-%d", name, topicN.Add(1)) }

func client(t *testing.T, partitions int) *Client {
	t.Helper()
	c, err := Open(context.Background(), Config{URL: natsURL, EnsureStreams: true, Partitions: partitions, ReconnectWait: 200 * time.Millisecond}, quiet)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = c.Stop(ctx)
	})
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
		time.Sleep(20 * time.Millisecond)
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
	return slices.Clone(c.items)
}

// deadLetters collects what reaches a dead-letter topic.
func deadLetters(t *testing.T, c *Client, dlq string) *collector[Message[[]byte]] {
	t.Helper()
	got := &collector[Message[[]byte]]{}
	run(t, NewConsumer(c, ConsumerConfig{Topic: dlq, Subscription: "inspect"}, func(_ context.Context, m Message[[]byte]) error {
		got.add(m)
		return nil
	}, WithConsumerCodec(Raw())))
	return got
}

func TestIntegrationSendAndReceive(t *testing.T) {
	c := client(t, 4)
	tp := topic("roundtrip")
	got := &collector[Message[payslip]]{}
	run(t, NewProducer[payslip](c, tp), NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "mailer"}, func(_ context.Context, m Message[payslip]) error {
		got.add(m)
		return nil
	}))
	ctx := meta.WithRequestID(context.Background(), "req_1")
	at := time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)
	if err := NewProducer[payslip](c, tp).SendMessage(ctx, Message[payslip]{Key: "emp_1", Value: payslip{"emp_1", 500}, EventTime: at, Properties: map[string]string{"x": "y"}}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the message", func() bool { return len(got.all()) == 1 })
	m := got.all()[0]
	if m.Value != (payslip{"emp_1", 500}) || m.Key != "emp_1" || m.Topic != tp || !m.EventTime.Equal(at) ||
		m.Properties[PropRequestID] != "req_1" || m.Properties["x"] != "y" || m.Redeliveries != 0 || m.ID == "" {
		t.Errorf("received %+v", m)
	}
}

func TestIntegrationRedeliveryWithBackoff(t *testing.T) {
	c := client(t, 1)
	tp := topic("retry")
	var times collector[time.Time]
	cs := NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "s", NackMinDelay: 300 * time.Millisecond}, func(_ context.Context, m Message[string]) error {
		times.add(time.Now())
		if m.Redeliveries < 2 {
			return errors.New("not yet")
		}
		return nil
	}, WithConsumerCodec(String()))
	run(t, cs)
	if err := NewProducer(c, tp, WithCodec(String())).Send(context.Background(), "k", "v"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "three deliveries", func() bool { return len(times.all()) == 3 })
	ts := times.all()
	if d := ts[1].Sub(ts[0]); d < 250*time.Millisecond {
		t.Errorf("first redelivery after %v, want about 300ms", d)
	}
	if d := ts[2].Sub(ts[1]); d < 550*time.Millisecond {
		t.Errorf("second redelivery after %v, want about 600ms (doubled)", d)
	}
	time.Sleep(500 * time.Millisecond)
	if n := len(times.all()); n != 3 {
		t.Errorf("acknowledged message delivered %d times", n)
	}
}

func TestIntegrationInvalidGoesStraightToDLQ(t *testing.T) {
	c := client(t, 2)
	tp := topic("invalid")
	calls := atomic.Int32{}
	run(t, NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "s"}, func(_ context.Context, m Message[payslip]) error {
		calls.Add(1)
		if m.Value.Net < 0 {
			return errs.Invalid("net pay cannot be negative")
		}
		return nil
	}))
	dead := deadLetters(t, c, tp+"-s-DLQ")
	ctx := context.Background()
	_ = NewProducer[payslip](c, tp).Send(ctx, "emp_1", payslip{"emp_1", -1})
	_ = NewProducer(c, tp, WithCodec(String())).Send(ctx, "emp_2", "{not json")
	waitFor(t, "two dead letters", func() bool { return len(dead.all()) == 2 })
	reasons := map[string]string{}
	for _, d := range dead.all() {
		reasons[d.Key] = d.Properties[PropDeadReason]
	}
	if reasons["emp_1"] != "net pay cannot be negative" || reasons["emp_2"] == "" {
		t.Errorf("reasons = %v", reasons)
	}
	time.Sleep(500 * time.Millisecond)
	if n := calls.Load(); n != 1 {
		t.Errorf("handler called %d times; invalid messages must not be retried", n)
	}
}

func TestIntegrationMaxRedeliveriesGoesToDLQ(t *testing.T) {
	c := client(t, 1)
	tp := topic("maxredeliver")
	calls := atomic.Int32{}
	run(t, NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "s", MaxRedeliveries: 2, NackMinDelay: 50 * time.Millisecond}, func(context.Context, Message[string]) error {
		calls.Add(1)
		return errors.New("still down")
	}, WithConsumerCodec(String())))
	dead := deadLetters(t, c, tp+"-s-DLQ")
	_ = NewProducer(c, tp, WithCodec(String())).Send(context.Background(), "k", "v")
	waitFor(t, "a dead letter", func() bool { return len(dead.all()) == 1 })
	if n := calls.Load(); n != 3 {
		t.Errorf("handled %d times, want 3 (the first delivery and 2 redeliveries)", n)
	}
	if r := dead.all()[0].Properties[PropDeadReason]; r != "failed after 2 redeliveries: still down" {
		t.Errorf("reason = %q", r)
	}
}

func TestIntegrationDeduplication(t *testing.T) {
	c := client(t, 2)
	tp := topic("dedup")
	got := &collector[string]{}
	run(t, NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "s"}, func(_ context.Context, m Message[string]) error {
		got.add(m.Value)
		return nil
	}, WithConsumerCodec(String())))
	p := NewProducer(c, tp, WithCodec(String()))
	ctx := context.Background()
	for range 3 { // a client retrying after a lost acknowledgement
		if err := p.SendMessage(ctx, Message[string]{ID: "evt_1", Key: "k", Value: "once"}); err != nil {
			t.Fatal(err)
		}
	}
	_ = p.SendMessage(ctx, Message[string]{ID: "evt_2", Key: "k", Value: "twice"})
	waitFor(t, "two messages", func() bool { return len(got.all()) == 2 })
	time.Sleep(500 * time.Millisecond)
	if all := got.all(); !slices.Equal(all, []string{"once", "twice"}) {
		t.Errorf("received %v", all)
	}
}

// Two replicas share a subscription, keys are interleaved, handlers take
// varying time and some deliveries fail: each key's messages must still be
// handled in the order they were sent, with nothing lost or repeated.
func TestIntegrationPerKeyOrderingAcrossReplicas(t *testing.T) {
	tp := topic("ordering")
	const keys, perKey = 6, 25
	type seen struct {
		replica, key string
		seq          int
	}
	got := &collector[seen]{}
	var failed sync.Map
	handler := func(replica string) Handler[string] {
		return func(_ context.Context, m Message[string]) error {
			seq, _ := strconv.Atoi(m.Value)
			if seq%7 == 3 { // fail the first delivery of some messages
				if _, again := failed.LoadOrStore(m.Key+m.Value, true); !again {
					return errors.New("transient")
				}
			}
			time.Sleep(time.Duration(seq%3) * 2 * time.Millisecond)
			got.add(seen{replica, m.Key, seq})
			return nil
		}
	}
	for _, replica := range []string{"a", "b"} {
		c := client(t, 4)
		run(t, NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "projector", NackMinDelay: 20 * time.Millisecond, Concurrency: 4},
			handler(replica), WithConsumerCodec(String())))
	}
	p := NewProducer(client(t, 4), tp, WithCodec(String()))
	ctx := context.Background()
	for seq := range perKey {
		for k := range keys {
			if err := p.Send(ctx, "key-"+strconv.Itoa(k), strconv.Itoa(seq)); err != nil {
				t.Fatal(err)
			}
		}
	}
	waitFor(t, "every message", func() bool { return len(got.all()) == keys*perKey })
	time.Sleep(300 * time.Millisecond)
	all := got.all()
	if len(all) != keys*perKey {
		t.Fatalf("handled %d messages, want %d", len(all), keys*perKey)
	}
	next := map[string]int{}
	replicas := map[string]int{}
	for _, s := range all {
		if s.seq != next[s.key] {
			t.Fatalf("%s: got %d, want %d", s.key, s.seq, next[s.key])
		}
		next[s.key]++
		replicas[s.replica]++
	}
	if len(replicas) != 2 {
		t.Errorf("one replica handled everything: %v", replicas)
	}
}

func TestIntegrationDeliverAt(t *testing.T) {
	c := client(t, 2)
	tp := topic("scheduled")
	got := &collector[time.Time]{}
	run(t, NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "s"}, func(context.Context, Message[string]) error {
		got.add(time.Now())
		return nil
	}, WithConsumerCodec(String())))
	sent := time.Now()
	err := NewProducer(c, tp, WithCodec(String())).SendMessage(context.Background(), Message[string]{Key: "k", Value: "later", DeliverAt: sent.Add(2 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the scheduled message", func() bool { return len(got.all()) == 1 })
	if d := got.all()[0].Sub(sent); d < time.Second {
		t.Errorf("delivered after %v, want about 2s", d)
	}
}

// The porm outbox relay publishes through NewPublisher.
func TestIntegrationOutboxRelay(t *testing.T) {
	ctx := context.Background()
	pgc, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "postgres:17-alpine",
			ExposedPorts: []string{"5432/tcp"},
			Env:          map[string]string{"POSTGRES_USER": "gk", "POSTGRES_PASSWORD": "gk", "POSTGRES_DB": "gk"},
			WaitingFor: wait.ForAll(
				wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
				wait.ForListeningPort("5432/tcp"),
			).WithDeadline(time.Minute),
		},
		Started: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pgc.Terminate(ctx) })
	host, _ := pgc.Host(ctx)
	port, _ := pgc.MappedPort(ctx, "5432/tcp")
	db, err := pg.Open(ctx, pg.Config{URL: fmt.Sprintf("postgres://gk:gk@%s:%s/gk?sslmode=disable", host, port.Port())})
	if err != nil {
		t.Fatal(err)
	}
	run(t, db)
	if err := porm.CreateOutbox(ctx, db); err != nil {
		t.Fatal(err)
	}

	c := client(t, 2)
	tp := topic("outbox")
	got := &collector[event.Message]{}
	mux := event.NewMux()
	mux.HandleFunc("payroll.paid", func(_ context.Context, m event.Message) error { got.add(m); return nil })
	run(t, NewEventConsumer(c, ConsumerConfig{Topic: tp, Subscription: "s"}, mux))
	run(t, porm.NewRelay(db, NewPublisher(c, tp), porm.WithRelayLogger(c.log)))

	msg := event.Message{ID: "evt_1", Name: "payroll.paid", Key: "run_1", Time: time.Now().UTC().Truncate(time.Millisecond), Data: []byte(`{"run":"run_1"}`)}
	if err := porm.AddToOutbox(ctx, db, msg); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the relayed event", func() bool { return len(got.all()) == 1 })
	e := got.all()[0]
	if e.ID != "evt_1" || e.Key != "run_1" || e.Topic != tp || string(e.Data) != `{"run":"run_1"}` || !e.Time.Equal(msg.Time) {
		t.Errorf("relayed %+v", e)
	}
}

type paid struct {
	Run string `json:"run"`
}

func (paid) EventName() string { return "payroll.paid" }

// plug/events routes and encodes; the publisher and event consumer follow it.
func TestIntegrationEventsCatalog(t *testing.T) {
	tp := "persistent://acme/payroll/" + topic("events")
	catalog, err := events.New(events.Topic(tp, events.JSON(), paid{}))
	if err != nil {
		t.Fatal(err)
	}
	c := client(t, 2)
	got := &collector[paid]{}
	mux := event.NewMux(event.WithDecoder(catalog))
	event.Handle(mux, func(_ context.Context, e paid) error { got.add(e); return nil })
	pub := NewPublisher(c, "", WithRouter(catalog))
	run(t, pub, NewEventConsumer(c, ConsumerConfig{Topic: tp, Subscription: "search"}, mux))

	m, err := catalog.Encode(ddd.Envelope{ID: "evt_9", Name: "payroll.paid", Event: paid{Run: "run_9"}, AggregateID: "run_9"})
	if err != nil {
		t.Fatal(err)
	}
	if err := pub.Publish(context.Background(), m); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the decoded event", func() bool { return len(got.all()) == 1 })
	if got.all()[0].Run != "run_9" {
		t.Errorf("got %+v", got.all())
	}
}

// Runs last: it restarts the server.
func TestIntegrationZReconnectAfterRestart(t *testing.T) {
	c := client(t, 2)
	tp := topic("restart")
	got := &collector[string]{}
	run(t, NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "s"}, func(_ context.Context, m Message[string]) error {
		got.add(m.Value)
		return nil
	}, WithConsumerCodec(String())))
	p := NewProducer(c, tp, WithCodec(String()))
	ctx := context.Background()
	if err := p.Send(ctx, "k", "before"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the first message", func() bool { return len(got.all()) == 1 })

	timeout := 5 * time.Second
	if err := server.Stop(ctx, &timeout); err != nil {
		t.Fatal(err)
	}
	if err := server.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the reconnect", func() bool { return c.Check(ctx) == nil })
	waitFor(t, "a send to succeed", func() bool { return p.Send(ctx, "k", "after") == nil })
	waitFor(t, "the message after the restart", func() bool { return slices.Contains(got.all(), "after") })
}

// Runs after the server restart above, and restarts it again: a broadcast
// consumer's ephemeral, in-memory consumer doesn't survive the restart, so
// it must be recreated once the client reconnects.
func TestIntegrationZZBroadcastSurvivesRestart(t *testing.T) {
	c := client(t, 2)
	tp := topic("broadcastrestart")
	got := &collector[string]{}
	cs := NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "cache", Broadcast: true}, func(_ context.Context, m Message[string]) error {
		got.add(m.Value)
		return nil
	}, WithConsumerCodec(String()))
	run(t, cs)
	p := NewProducer(c, tp, WithCodec(String()))
	ctx := context.Background()
	if err := p.Send(ctx, "k", "before"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the first message", func() bool { return len(got.all()) == 1 })

	timeout := 5 * time.Second
	if err := server.Stop(ctx, &timeout); err != nil {
		t.Fatal(err)
	}
	if err := server.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the reconnect", func() bool { return c.Check(ctx) == nil })
	waitFor(t, "a send to succeed", func() bool { return p.Send(ctx, "k", "after") == nil })
	waitFor(t, "the message after the restart", func() bool { return slices.Contains(got.all(), "after") })
	if all := got.all(); all[0] != "before" || slices.Contains(all[1:], "before") {
		t.Errorf("received %v; the first message came again", all)
	}
}
