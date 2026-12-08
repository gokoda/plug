package nats

import (
	"context"
	"maps"
	"time"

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
// (Topics() []string) gets their streams resolved when the publisher
// starts, so a missing stream fails start-up rather than the first publish.
func WithRouter(r event.Router) PublisherOption {
	return func(p *Publisher) {
		p.topicFor = r.Route
		if l, ok := r.(interface{ Topics() []string }); ok {
			p.known = l.Topics()
		}
	}
}

// Publisher sends core/event messages to NATS: it is an event.Publisher, so
// it plugs into porm's outbox relay. The message key, time and data become
// the key and event-time headers and the payload; the ID and name travel as
// the event-id and event-name headers, with the message's own headers. The
// event ID is also the JetStream message ID, so an event the relay sends
// twice (after a crash between publishing and marking it sent) is stored
// once.
type Publisher struct {
	c        *Client
	topic    string
	topicFor func(event.Message) string
	known    []string // topics to resolve at Start, besides the default
}

var _ event.Publisher = (*Publisher)(nil)

// NewPublisher returns a publisher that sends to topic, the default for
// messages WithTopicFunc or WithRouter don't route; "" means every message
// must be routed.
func NewPublisher(c *Client, topic string, opts ...PublisherOption) *Publisher {
	p := &Publisher{c: c, topic: topic}
	for _, o := range opts {
		o(p)
	}
	return p
}

// Name returns the component name.
func (p *Publisher) Name() string {
	if p.topic == "" {
		return "nats-publisher"
	}
	return "nats-publisher:" + p.topic
}

// Start resolves the streams of the default topic and the router's topics.
func (p *Publisher) Start(ctx context.Context) error {
	topics := p.known
	if p.topic != "" {
		topics = append([]string{p.topic}, topics...)
	}
	for _, t := range topics {
		if _, err := p.c.resolve(ctx, t); err != nil {
			return err
		}
	}
	return nil
}

// Stop does nothing: publishes wait for their acknowledgement.
func (p *Publisher) Stop(context.Context) error { return nil }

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
			return errs.Invalid("nats: no topic for event %s: route it, or give the publisher a default topic", m.Name)
		}
		props := maps.Clone(m.Headers)
		if props == nil {
			props = map[string]string{}
		}
		props[PropEventID], props[PropEventName] = m.ID, m.Name
		if err := p.c.publish(ctx, topic, m.Key, m.ID, m.Data, props, m.Time, time.Time{}); err != nil {
			return err
		}
	}
	return nil
}

// ToEvent turns a received message with raw bytes back into the
// event.Message a Publisher sent. Messages from other producers get the
// message ID and the topic as their ID and name.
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
