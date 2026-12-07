package pulsar

import (
	"context"
	"sync"
	"time"

	ap "github.com/apache/pulsar-client-go/pulsar"

	"github.com/gokoda/core/errs"
)

// ProducerOption configures a Producer.
type ProducerOption[T any] func(*Producer[T])

// WithCodec sets how values are encoded (default JSON). A SchemaCodec such
// as JSONSchema or ProtoSchema also registers its schema with the broker.
func WithCodec[T any](c Codec[T]) ProducerOption[T] { return func(p *Producer[T]) { p.codec = c } }

// WithProducerOptions adjusts the native producer options (batching,
// compression, access mode …) before the producer is created.
func WithProducerOptions[T any](fn func(*ap.ProducerOptions)) ProducerOption[T] {
	return func(p *Producer[T]) { p.native = fn }
}

// Producer sends values of type T to one topic. It is an app.Component:
// Start creates the producer, so a broker that can't be reached fails
// start-up; Send creates it on first use if Start wasn't called. It is
// safe for concurrent use.
type Producer[T any] struct {
	c      *Client
	topic  string
	codec  Codec[T]
	native func(*ap.ProducerOptions)

	mu sync.Mutex
	p  ap.Producer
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
func (p *Producer[T]) Name() string { return "pulsar-producer:" + p.topic }

// Start creates the producer on the broker.
func (p *Producer[T]) Start(ctx context.Context) error {
	_, err := p.producerCtx(ctx)
	return err
}

// Stop flushes and closes the producer.
func (p *Producer[T]) Stop(context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.p != nil {
		_ = p.p.FlushWithCtx(context.Background())
		p.p.Close()
		p.p = nil
	}
	return nil
}

func (p *Producer[T]) producer() (ap.Producer, error) { return p.producerCtx(context.Background()) }

func (p *Producer[T]) producerCtx(ctx context.Context) (ap.Producer, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.p != nil {
		return p.p, nil
	}
	o := ap.ProducerOptions{Topic: p.topic, DisableBatching: true, Schema: schemaOf(p.codec)}
	if p.native != nil {
		p.native(&o)
	}
	var prod ap.Producer
	err := p.c.withTopics(ctx, []string{p.topic}, func() (err error) {
		prod, err = p.c.c.CreateProducer(o)
		return err
	})
	if err != nil {
		return nil, errs.Wrap(err, errs.KindUnavailable, "cannot create a producer for %s", p.topic)
	}
	p.p = prod
	return prod, nil
}

// Send encodes v and sends it with the given ordering key, waiting for the
// broker to acknowledge it.
func (p *Producer[T]) Send(ctx context.Context, key string, v T) error {
	return p.SendMessage(ctx, Message[T]{Key: key, Value: v})
}

// SendMessage sends a message with properties, an event time and,
// optionally, a delivery time (DeliverAt). The request ID in ctx is added
// as a property.
func (p *Producer[T]) SendMessage(ctx context.Context, m Message[T]) error {
	data, err := p.codec.Encode(m.Value)
	if err != nil {
		return errs.Wrap(err, errs.KindInvalid, "cannot encode a message for %s", p.topic)
	}
	return send(ctx, p.producer, p.topic, m.Key, data, m.Properties, m.EventTime, m.DeliverAt)
}

// send is shared by Producer and Publisher.
func send(ctx context.Context, get func() (ap.Producer, error), topic, key string, data []byte, props map[string]string, at, deliverAt time.Time) error {
	prod, err := get()
	if err != nil {
		return err
	}
	if at.IsZero() {
		at = time.Now()
	}
	ctx, span := startSend(ctx, topic)
	defer span.End()
	props = outProperties(ctx, props)
	injectTrace(ctx, props)
	_, err = prod.Send(ctx, &ap.ProducerMessage{
		Payload:    data,
		Key:        key,
		Properties: props,
		EventTime:  at,
		DeliverAt:  deliverAt,
	})
	if err != nil {
		failSpan(span, err)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errs.Wrap(err, errs.KindUnavailable, "cannot send to %s", topic)
	}
	return nil
}
