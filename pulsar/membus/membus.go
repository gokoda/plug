// Package membus is an in-memory stand-in for Pulsar in unit tests. It
// follows the pulsar package's semantics, synchronously:
//
//	bus := membus.New()
//	payslips := membus.NewProducer[Payslip](bus, "payslips")
//	membus.Subscribe(bus, "payslips", "mailer", handler) // a pulsar.Handler[Payslip]
//	_ = payslips.Send(ctx, "emp_1", slip)                // runs handler before returning
//	bus.DeadLetters("payslips")                          // messages the handler rejected
//
// Values go through the codec (JSON by default), so encoding mistakes show
// up as they would in production. A handler returning nil acknowledges; an
// errs.KindInvalid error or a payload that doesn't decode dead-letters the
// message at once; any other error redelivers it immediately, up to
// MaxRedeliveries (default 3), then dead-letters it. Send never reports
// handler errors, just as a real producer doesn't. Messages with DeliverAt
// are delivered at once, keeping the time on the recorded message, so tests
// don't wait.
//
// The bus is also a core/event.Publisher (see Publisher) and can dispatch
// events to a core/event.Mux (see SubscribeEvents).
//
// To swap Pulsar for membus in a service, depend on a small interface such
// as interface{ Send(ctx context.Context, key string, v T) error }, which
// both *pulsar.Producer[T] and *membus.Producer[T] satisfy.
package membus

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/event"
	"github.com/gokoda/core/meta"
	"github.com/gokoda/plug/pulsar"
)

// Bus holds topics, subscriptions and what was delivered.
type Bus struct {
	// MaxRedeliveries of a failing message before it is dead-lettered (default 3).
	MaxRedeliveries int

	mu      sync.Mutex
	seq     int
	subs    map[string][]*subscription
	sent    map[string][]pulsar.Message[[]byte]
	dead    map[string][]pulsar.Message[[]byte]
	deliver sync.Mutex // one delivery at a time keeps handlers ordered
}

type subscription struct {
	name    string
	handler func(context.Context, pulsar.Message[[]byte]) error
}

// New returns an empty bus.
func New() *Bus {
	return &Bus{
		MaxRedeliveries: 3,
		subs:            map[string][]*subscription{},
		sent:            map[string][]pulsar.Message[[]byte]{},
		dead:            map[string][]pulsar.Message[[]byte]{},
	}
}

// Messages returns what was sent to topic, encoded, in order.
func (b *Bus) Messages(topic string) []pulsar.Message[[]byte] {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.sent[topic])
}

// DeadLetters returns the messages of topic that subscribers dead-lettered,
// with the reason in the pulsar.PropDeadReason property.
func (b *Bus) DeadLetters(topic string) []pulsar.Message[[]byte] {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.dead[topic])
}

// send records m and delivers it to every subscription of its topic.
func (b *Bus) send(ctx context.Context, m pulsar.Message[[]byte]) {
	b.mu.Lock()
	b.seq++
	m.ID = "mem:" + strconv.Itoa(b.seq)
	if m.EventTime.IsZero() {
		m.EventTime = time.Now()
	}
	m.Properties = maps.Clone(m.Properties)
	if m.Properties == nil {
		m.Properties = map[string]string{}
	}
	if id := meta.RequestID(ctx); id != "" && m.Properties[pulsar.PropRequestID] == "" {
		m.Properties[pulsar.PropRequestID] = id
	}
	b.sent[m.Topic] = append(b.sent[m.Topic], m)
	subs := slices.Clone(b.subs[m.Topic])
	b.mu.Unlock()

	b.deliver.Lock()
	defer b.deliver.Unlock()
	for _, s := range subs {
		b.deliverTo(s, m)
	}
}

func (b *Bus) deliverTo(s *subscription, m pulsar.Message[[]byte]) {
	ctx := meta.WithRequestID(context.Background(), m.Properties[pulsar.PropRequestID])
	for attempt := 0; ; attempt++ {
		m.Redeliveries = attempt
		err := call(ctx, s, m)
		switch {
		case err == nil:
			return
		case errs.Is(err, errs.KindInvalid) || attempt >= b.MaxRedeliveries:
			dead := m
			dead.Properties = maps.Clone(m.Properties)
			dead.Properties[pulsar.PropDeadReason] = err.Error()
			b.mu.Lock()
			b.dead[m.Topic] = append(b.dead[m.Topic], dead)
			b.mu.Unlock()
			return
		}
	}
}

func call(ctx context.Context, s *subscription, m pulsar.Message[[]byte]) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("handler panicked: %v", p)
		}
	}()
	return s.handler(ctx, m)
}

// Producer sends values of type T to one topic of a bus.
type Producer[T any] struct {
	bus   *Bus
	topic string
	codec pulsar.Codec[T]
}

// NewProducer returns a producer for topic, encoding with codec (default JSON).
func NewProducer[T any](b *Bus, topic string, codec ...pulsar.Codec[T]) *Producer[T] {
	p := &Producer[T]{bus: b, topic: topic, codec: pulsar.JSON[T]()}
	if len(codec) > 0 {
		p.codec = codec[0]
	}
	return p
}

// Send encodes v and delivers it to the topic's subscriptions before returning.
func (p *Producer[T]) Send(ctx context.Context, key string, v T) error {
	return p.SendMessage(ctx, pulsar.Message[T]{Key: key, Value: v})
}

// SendMessage is Send with properties and an event time.
func (p *Producer[T]) SendMessage(ctx context.Context, m pulsar.Message[T]) error {
	data, err := p.codec.Encode(m.Value)
	if err != nil {
		return errs.Wrap(err, errs.KindInvalid, "cannot encode a message for %s", p.topic)
	}
	p.bus.send(ctx, pulsar.Message[[]byte]{Key: m.Key, Topic: p.topic, Value: data, Properties: m.Properties, EventTime: m.EventTime, DeliverAt: m.DeliverAt})
	return nil
}

// Subscribe registers h for topic under a subscription name, decoding with
// codec (default JSON). Each subscription gets every message once.
func Subscribe[T any](b *Bus, topic, name string, h pulsar.Handler[T], codec ...pulsar.Codec[T]) {
	c := pulsar.JSON[T]()
	if len(codec) > 0 {
		c = codec[0]
	}
	s := &subscription{name: name, handler: func(ctx context.Context, m pulsar.Message[[]byte]) error {
		v, err := c.Decode(m.Value)
		if err != nil {
			if !errs.Is(err, errs.KindInvalid) {
				err = errs.Wrap(err, errs.KindInvalid, "cannot decode the message")
			}
			return err
		}
		return h(ctx, pulsar.Message[T]{ID: m.ID, Key: m.Key, Topic: m.Topic, Value: v,
			Properties: m.Properties, EventTime: m.EventTime, Redeliveries: m.Redeliveries})
	}}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.subs[topic] = append(b.subs[topic], s)
}

// Publisher returns a core/event.Publisher that sends to topic, like
// pulsar.NewPublisher.
func (b *Bus) Publisher(topic string) event.Publisher { return publisher{b, topic} }

type publisher struct {
	b     *Bus
	topic string
}

func (p publisher) Publish(ctx context.Context, msgs ...event.Message) error {
	for _, m := range msgs {
		props := maps.Clone(m.Headers)
		if props == nil {
			props = map[string]string{}
		}
		props[pulsar.PropEventID], props[pulsar.PropEventName] = m.ID, m.Name
		p.b.send(ctx, pulsar.Message[[]byte]{Key: m.Key, Topic: p.topic, Value: m.Data, Properties: props, EventTime: m.Time})
	}
	return nil
}

// SubscribeEvents dispatches the events published to topic to mux, like
// pulsar.NewEventConsumer.
func SubscribeEvents(b *Bus, topic, name string, mux *event.Mux) {
	Subscribe(b, topic, name, func(ctx context.Context, m pulsar.Message[[]byte]) error {
		return mux.Dispatch(ctx, pulsar.ToEvent(m))
	}, pulsar.Raw())
}
