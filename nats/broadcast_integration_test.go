//go:build integration

package nats

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/gokoda/core/event"
)

// consumerNames lists the server-side consumers on topic's stream whose
// names start with prefix.
func consumerNames(t *testing.T, c *Client, topic, prefix string) []string {
	t.Helper()
	r, err := routeOf(topic)
	if err != nil {
		t.Fatal(err)
	}
	s, err := c.js.Stream(context.Background(), r.stream)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	lister := s.ConsumerNames(context.Background())
	for n := range lister.Name() {
		if strings.HasPrefix(n, prefix) {
			names = append(names, n)
		}
	}
	if err := lister.Err(); err != nil {
		t.Fatal(err)
	}
	return names
}

func broadcastTo(c *Client, tp string, got *collector[string], opts ...func(*ConsumerConfig)) *Consumer[string] {
	cfg := ConsumerConfig{Topic: tp, Subscription: "cache", Broadcast: true}
	for _, o := range opts {
		o(&cfg)
	}
	return NewConsumer(c, cfg, func(_ context.Context, m Message[string]) error {
		got.add(m.Key + "=" + m.Value)
		return nil
	}, WithConsumerCodec(String()))
}

// Two replicas each get every message, in the order sent, while a shared
// subscription on the same topic still splits the work between them.
func TestIntegrationBroadcastEveryReplicaGetsEveryMessage(t *testing.T) {
	tp := topic("broadcast")
	var replicas [2]*collector[string]
	shared := &collector[string]{}
	for i := range replicas {
		c := client(t, 4)
		replicas[i] = &collector[string]{}
		run(t, broadcastTo(c, tp, replicas[i]), NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "work"}, func(_ context.Context, m Message[string]) error {
			shared.add(m.Value)
			return nil
		}, WithConsumerCodec(String())))
	}
	p := NewProducer(client(t, 4), tp, WithCodec(String()))
	var want []string
	for i := range 40 {
		k, v := "user-"+strconv.Itoa(i%5), strconv.Itoa(i)
		if err := p.Send(context.Background(), k, v); err != nil {
			t.Fatal(err)
		}
		want = append(want, k+"="+v)
	}
	for i, r := range replicas {
		waitFor(t, "replica "+strconv.Itoa(i)+" to get every message", func() bool { return len(r.all()) == len(want) })
	}
	waitFor(t, "the shared subscription", func() bool { return len(shared.all()) == len(want) })
	time.Sleep(300 * time.Millisecond)
	for i, r := range replicas {
		if got := r.all(); !slices.Equal(got, want) {
			t.Errorf("replica %d got %v, want %v", i, got, want)
		}
	}
	if n := len(shared.all()); n != len(want) {
		t.Errorf("the shared subscription handled %d messages, want %d", n, len(want))
	}
}

func TestIntegrationBroadcastStartsAtNewMessages(t *testing.T) {
	c := client(t, 2)
	tp := topic("broadcastnew")
	p := NewProducer(c, tp, WithCodec(String()))
	ctx := context.Background()
	if err := p.Send(ctx, "k", "old"); err != nil {
		t.Fatal(err)
	}
	got := &collector[string]{}
	run(t, broadcastTo(client(t, 2), tp, got))
	if err := p.Send(ctx, "k", "new"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the new message", func() bool { return len(got.all()) >= 1 })
	time.Sleep(300 * time.Millisecond)
	if all := got.all(); !slices.Equal(all, []string{"k=new"}) {
		t.Errorf("received %v, want only the new message", all)
	}
}

// Failures are dropped: no retries, no dead letters, and later messages
// carry on.
func TestIntegrationBroadcastDropsFailures(t *testing.T) {
	c := client(t, 1)
	tp := topic("broadcastfail")
	calls := &collector[string]{}
	run(t, NewConsumer(c, ConsumerConfig{Topic: tp, Subscription: "cache", Broadcast: true}, func(_ context.Context, m Message[payslip]) error {
		calls.add(m.Key)
		if m.Key == "fails" {
			return errors.New("boom")
		}
		if m.Key == "panics" {
			panic("boom")
		}
		return nil
	}))
	ctx := context.Background()
	_ = NewProducer[payslip](c, tp).Send(ctx, "fails", payslip{})
	_ = NewProducer[payslip](c, tp).Send(ctx, "panics", payslip{})
	_ = NewProducer(c, tp, WithCodec(String())).Send(ctx, "undecodable", "{oops")
	_ = NewProducer[payslip](c, tp).Send(ctx, "ok", payslip{})
	waitFor(t, "the last message", func() bool { return slices.Contains(calls.all(), "ok") })
	time.Sleep(500 * time.Millisecond)
	if all := calls.all(); !slices.Equal(all, []string{"fails", "panics", "ok"}) {
		t.Errorf("handled %v; failures must not be retried", all)
	}
	if _, err := c.js.Stream(ctx, strings.ToUpper(tp+"-cache-DLQ")); !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Errorf("a dead-letter stream was set up: %v", err)
	}
}

// Stop removes the server-side consumer at once; a replica that dies
// without stopping has its consumer removed after the inactive threshold.
func TestIntegrationBroadcastLeavesNothingBehind(t *testing.T) {
	tp := topic("broadcastgone")
	admin := client(t, 2)
	if err := NewProducer(admin, tp, WithCodec(String())).Send(context.Background(), "k", "v"); err != nil {
		t.Fatal(err)
	}

	stopped := broadcastTo(client(t, 2), tp, &collector[string]{})
	if err := stopped.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	prefix := stopped.name + "_"
	if names := consumerNames(t, admin, tp, prefix); len(names) != 1 {
		t.Fatalf("consumers while running: %v, want one", names)
	}
	if err := stopped.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if names := consumerNames(t, admin, tp, prefix); len(names) != 0 {
		t.Errorf("consumers after Stop: %v", names)
	}

	dying := client(t, 2)
	crashed := broadcastTo(dying, tp, &collector[string]{}, func(c *ConsumerConfig) { c.InactiveThreshold = time.Second })
	run(t, crashed)
	prefix = crashed.name + "_"
	if names := consumerNames(t, admin, tp, prefix); len(names) != 1 {
		t.Fatalf("consumers while running: %v, want one", names)
	}
	dying.stopping.Store(true)
	dying.nc.Close() // the replica is gone, without a chance to clean up
	waitFor(t, "the server to remove the dead replica's consumer", func() bool { return len(consumerNames(t, admin, tp, prefix)) == 0 })
}

// The server dropping the consumer while the client stays connected (an
// operator deleting it, say) doesn't stop the messages.
func TestIntegrationBroadcastRecreatedWhenDeleted(t *testing.T) {
	c := client(t, 2)
	tp := topic("broadcastdeleted")
	got := &collector[string]{}
	cs := broadcastTo(c, tp, got)
	run(t, cs)
	p := NewProducer(c, tp, WithCodec(String()))
	ctx := context.Background()
	if err := p.Send(ctx, "k", "before"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the first message", func() bool { return len(got.all()) == 1 })

	r, _ := routeOf(tp)
	for _, n := range consumerNames(t, c, tp, cs.name+"_") {
		if err := c.js.DeleteConsumer(ctx, r.stream, n); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Send(ctx, "k", "after"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the message after the deletion", func() bool { return slices.Contains(got.all(), "k=after") })
	if all := got.all(); !slices.Equal(all, []string{"k=before", "k=after"}) {
		t.Errorf("received %v", all)
	}
}

func TestIntegrationBroadcastEvents(t *testing.T) {
	tp := "persistent://acme/cache/" + topic("events")
	var a, b atomic.Int32
	for _, n := range []*atomic.Int32{&a, &b} {
		mux := event.NewMux()
		mux.HandleFunc("user.disabled", func(context.Context, event.Message) error { n.Add(1); return nil })
		run(t, NewEventConsumer(client(t, 2), ConsumerConfig{Topic: tp, Subscription: "cache", Broadcast: true}, mux))
	}
	pub := NewPublisher(client(t, 2), tp)
	if err := pub.Publish(context.Background(), event.Message{ID: "evt_1", Name: "user.disabled", Key: "usr_1", Data: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "both replicas", func() bool { return a.Load() == 1 && b.Load() == 1 })
}

// If nats.go gives up on the ordered consumer (its iterator closes), the
// consumer opens a new one where it left off.
func TestIntegrationBroadcastReopensAClosedIterator(t *testing.T) {
	c := client(t, 2)
	tp := topic("broadcastreopen")
	got := &collector[string]{}
	cs := broadcastTo(c, tp, got)
	run(t, cs)
	p := NewProducer(c, tp, WithCodec(String()))
	ctx := context.Background()
	if err := p.Send(ctx, "k", "1"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the first message", func() bool { return len(got.all()) == 1 })
	rd := cs.readers[0]
	first := rd.consumer().CachedInfo().Name
	rd.iter().Stop()
	waitFor(t, "a new ordered consumer", func() bool { return rd.consumer().CachedInfo().Name != first })
	for _, v := range []string{"2", "3"} {
		if err := p.Send(ctx, "k", v); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "the later messages", func() bool { return len(got.all()) == 3 })
	if all := got.all(); !slices.Equal(all, []string{"k=1", "k=2", "k=3"}) {
		t.Errorf("received %v", all)
	}
	waitFor(t, "the old consumer to be removed", func() bool { return !slices.Contains(consumerNames(t, c, tp, cs.name+"_"), first) })
}
