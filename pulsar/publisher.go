package pulsar

import (
	"context"
	"maps"
	"sync"
	"time"

	ap "github.com/apache/pulsar-client-go/pulsar"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/event"
)

// PublisherOption configures a Publisher.
type PublisherOption func(*Publisher)

// WithTopicFunc chooses the topic per message, for example by event name;
// return "" for the publisher's default topic.
func WithTopicFunc(fn func(m event.Message) string) PublisherOption {
	return func(p *Publisher) { p.topicFor = fn }
}

// WithRouter chooses the topic per message with r; messages it doesn't
// route go to the default topic. A router that also lists its topics
// (Topics() []string) gets a producer for each when the publisher starts,
// so a missing topic fails start-up rather than the first publish.
func WithRouter(r event.Router) PublisherOption {
	return func(p *Publisher) {
		p.topicFor = r.Route
		if l, ok := r.(interface{ Topics() []string }); ok {
			p.known = l.Topics()
		}
	}
}

// Publisher sends core/event messages to Pulsar: it is an event.Publisher,
// so it plugs into porm's outbox relay. The message key, time and data
// become the Pulsar key, event time and payload; the ID and name travel as
// the event-id and event-name properties, with the headers. It is an
// app.Component that closes its producers on Stop.
type Publisher struct {
	c        *Client
	topic    string
	topicFor func(event.Message) string
	known    []string // topics to open at Start, besides the default

	mu        sync.Mutex
	producers map[string]ap.Producer
}

var _ event.Publisher = (*Publisher)(nil)

// NewPublisher returns a publisher that sends to topic, the default for
// messages WithTopicFunc or WithRouter don't route; "" means every message
// must be routed.
func NewPublisher(c *Client, topic string, opts ...PublisherOption) *Publisher {
	p := &Publisher{c: c, topic: topic, producers: map[string]ap.Producer{}}
	for _, o := range opts {
		o(p)
	}
	return p
}

// Name returns the component name.
func (p *Publisher) Name() string {
	if p.topic == "" {
		return "pulsar-publisher"
	}
	return "pulsar-publisher:" + p.topic
}

// Start creates the producers for the default topic and the router's
// topics.
func (p *Publisher) Start(ctx context.Context) error {
	topics := p.known
	if p.topic != "" {
		topics = append([]string{p.topic}, topics...)
	}
	for _, t := range topics {
		if _, err := p.producer(ctx, t); err != nil {
			return err
		}
	}
	return nil
}

// Stop closes every producer.
func (p *Publisher) Stop(context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for t, prod := range p.producers {
		_ = prod.FlushWithCtx(context.Background())
		prod.Close()
		delete(p.producers, t)
	}
	return nil
}

func (p *Publisher) producer(ctx context.Context, topic string) (ap.Producer, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if prod, ok := p.producers[topic]; ok {
		return prod, nil
	}
	var prod ap.Producer
	err := p.c.withTopics(ctx, []string{topic}, func() (err error) {
		prod, err = p.c.c.CreateProducer(ap.ProducerOptions{Topic: topic, DisableBatching: true})
		return err
	})
	if err != nil {
		return nil, errs.Wrap(err, errs.KindUnavailable, "cannot create a producer for %s", topic)
	}
	p.producers[topic] = prod
	return prod, nil
}

// Publish sends the messages in order, stopping at the first failure.
func (p *Publisher) Publish(ctx context.Context, msgs ...event.Message) error {
	for _, m := range msgs {
		topic := p.topic
		if p.topicFor != nil {
			if t := p.topicFor(m); t != "" {
				topic = t
			}
		}
		if topic == "" {
			return errs.Invalid("pulsar: no topic for event %s: route it, or give the publisher a default topic", m.Name)
		}
		props := maps.Clone(m.Headers)
		if props == nil {
			props = map[string]string{}
		}
		props[PropEventID], props[PropEventName] = m.ID, m.Name
		get := func() (ap.Producer, error) { return p.producer(ctx, topic) }
		if err := send(ctx, get, topic, m.Key, m.Data, props, m.Time, time.Time{}); err != nil {
			return err
		}
	}
	return nil
}

// ToEvent turns a received message with raw bytes back into the
// event.Message a Publisher sent. Messages from other producers get the
// Pulsar message ID and the topic as their ID and name.
func ToEvent(m Message[[]byte]) event.Message {
	headers := maps.Clone(m.Properties)
	id, name := headers[PropEventID], headers[PropEventName]
	delete(headers, PropEventID)
	delete(headers, PropEventName)
	if id == "" {
		id = m.ID
	}
	if name == "" {
		name = m.Topic
	}
	if len(headers) == 0 {
		headers = nil
	}
	return event.Message{ID: id, Name: name, Topic: m.Topic, Key: m.Key, Time: m.EventTime, Headers: headers, Data: m.Value}
}

// NewEventConsumer consumes messages sent by a Publisher and dispatches them
// to mux. Events that fail to decode are dead-lettered (the Mux reports
// them as errs.KindInvalid); events without a handler are acknowledged.
func NewEventConsumer(c *Client, cfg ConsumerConfig, mux *event.Mux) *Consumer[[]byte] {
	return NewConsumer(c, cfg, func(ctx context.Context, m Message[[]byte]) error {
		return mux.Dispatch(ctx, ToEvent(m))
	}, WithConsumerCodec(Raw()))
}
