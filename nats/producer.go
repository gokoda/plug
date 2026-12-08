package nats

import (
	"context"

	"github.com/gokoda/core/errs"
)

// ProducerOption configures a Producer.
type ProducerOption[T any] func(*Producer[T])

// WithCodec sets how values are encoded (default JSON).
func WithCodec[T any](c Codec[T]) ProducerOption[T] { return func(p *Producer[T]) { p.codec = c } }

// Producer sends values of type T to one topic. It is an app.Component:
// Start makes sure the topic's stream exists, so a broker that can't be
// reached fails start-up. It is safe for concurrent use.
type Producer[T any] struct {
	c     *Client
	topic string
	codec Codec[T]
}

// NewProducer returns a producer for topic.
func NewProducer[T any](c *Client, topic string, opts ...ProducerOption[T]) *Producer[T] {
	p := &Producer[T]{c: c, topic: topic, codec: JSON[T]()}
	for _, o := range opts {
		o(p)
	}
	return p
}

// Name returns the component name.
func (p *Producer[T]) Name() string { return "nats-producer:" + p.topic }

// Start resolves the topic's stream, creating it with EnsureStreams.
func (p *Producer[T]) Start(ctx context.Context) error {
	_, err := p.c.resolve(ctx, p.topic)
	return err
}

// Stop does nothing: sends wait for their acknowledgement, and the client
// drains the connection.
func (p *Producer[T]) Stop(context.Context) error { return nil }

// Send encodes v and sends it with the given ordering key, waiting for
// JetStream to store it.
func (p *Producer[T]) Send(ctx context.Context, key string, v T) error {
	return p.SendMessage(ctx, Message[T]{Key: key, Value: v})
}

// SendMessage sends a message with properties, an event time, a
// deduplication ID (Message.ID; a new one if empty) and, optionally, a
// delivery time (DeliverAt). The request ID in ctx is added as a property.
func (p *Producer[T]) SendMessage(ctx context.Context, m Message[T]) error {
	data, err := p.codec.Encode(m.Value)
	if err != nil {
		return errs.Wrap(err, errs.KindInvalid, "cannot encode a message for %s", p.topic)
	}
	return p.c.publish(ctx, p.topic, m.Key, m.ID, data, m.Properties, m.EventTime, m.DeliverAt)
}
