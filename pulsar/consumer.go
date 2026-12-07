package pulsar

import (
	"context"
	"fmt"
	"hash/fnv"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"time"

	ap "github.com/apache/pulsar-client-go/pulsar"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/log"
	"github.com/gokoda/core/meta"
)

// Handler handles one message. Return nil to acknowledge it. Return an
// errs.KindInvalid error for a message that can never be handled: it goes
// straight to the dead-letter topic. Any other error (or a panic)
// redelivers the message after a backoff; after MaxRedeliveries it is
// dead-lettered.
type Handler[T any] func(ctx context.Context, m Message[T]) error

// ConsumerConfig configures a Consumer.
type ConsumerConfig struct {
	Topic  string   // one topic, or
	Topics []string // several topics, or
	// TopicsPattern subscribes to every topic matching a regular expression
	// in one namespace, including topics created later, such as
	// "persistent://public/default/payroll-.*".
	TopicsPattern string
	Subscription  string // required: consumers sharing a subscription share the work

	// Mode is the subscription type: "key_shared" (default: per-key order
	// across replicas), "shared", "failover" or "exclusive".
	Mode string
	// Concurrency is how many messages one consumer handles at once
	// (default 1). Messages with the same key are still handled in order.
	Concurrency int
	// MaxRedeliveries before a failing message is dead-lettered (default 10).
	MaxRedeliveries uint32
	// DeadLetterTopic receives poison messages (default "<topic>-<subscription>-DLQ").
	DeadLetterTopic string
	// NackMinDelay and NackMaxDelay bound the exponential redelivery backoff
	// (defaults 1s and 1m).
	NackMinDelay time.Duration
	NackMaxDelay time.Duration
	// FromLatest starts a new subscription at the newest message instead of
	// the oldest retained one.
	FromLatest bool
}

func (c ConsumerConfig) withDefaults() (ConsumerConfig, error) {
	if c.Topic != "" {
		c.Topics = append([]string{c.Topic}, c.Topics...)
	}
	if len(c.Topics) == 0 && c.TopicsPattern == "" {
		return c, errs.Invalid("pulsar consumer: a topic or topics pattern is required")
	}
	if len(c.Topics) > 0 && c.TopicsPattern != "" {
		return c, errs.Invalid("pulsar consumer: use topics or a topics pattern, not both")
	}
	if c.Subscription == "" {
		return c, errs.Invalid("pulsar consumer: a subscription is required")
	}
	if c.Concurrency <= 0 {
		c.Concurrency = 1
	}
	if c.MaxRedeliveries == 0 {
		c.MaxRedeliveries = 10
	}
	if c.DeadLetterTopic == "" {
		if len(c.Topics) > 0 {
			c.DeadLetterTopic = c.Topics[0] + "-" + c.Subscription + "-DLQ"
		} else {
			// Same namespace as the pattern: ".../ns/payroll-.*" → ".../ns/<subscription>-DLQ".
			ns := c.TopicsPattern[:strings.LastIndex(c.TopicsPattern, "/")+1]
			c.DeadLetterTopic = ns + c.Subscription + "-DLQ"
		}
	}
	if c.NackMinDelay <= 0 {
		c.NackMinDelay = time.Second
	}
	if c.NackMaxDelay < c.NackMinDelay {
		c.NackMaxDelay = max(time.Minute, c.NackMinDelay)
	}
	return c, nil
}

func (c ConsumerConfig) subscriptionType() (ap.SubscriptionType, error) {
	switch c.Mode {
	case "", "key_shared":
		return ap.KeyShared, nil
	case "shared":
		return ap.Shared, nil
	case "failover":
		return ap.Failover, nil
	case "exclusive":
		return ap.Exclusive, nil
	default:
		return 0, errs.Invalid("pulsar consumer: unknown mode %q", c.Mode)
	}
}

// ConsumerOption configures a Consumer.
type ConsumerOption[T any] func(*Consumer[T])

// WithConsumerCodec sets how payloads are decoded (default JSON).
func WithConsumerCodec[T any](c Codec[T]) ConsumerOption[T] {
	return func(cs *Consumer[T]) { cs.codec = c }
}

// WithConsumerOptions adjusts the native consumer options before subscribing.
func WithConsumerOptions[T any](fn func(*ap.ConsumerOptions)) ConsumerOption[T] {
	return func(cs *Consumer[T]) { cs.native = fn }
}

// Consumer receives messages and passes them to a handler. It is an
// app.Component: Start subscribes (failing start-up if it can't), and if
// receiving fails later the app shuts down via app.Fail.
type Consumer[T any] struct {
	c       *Client
	cfg     ConsumerConfig
	cfgErr  error
	handler Handler[T]
	codec   Codec[T]
	native  func(*ap.ConsumerOptions)

	consumer ap.Consumer
	dlqMu    sync.Mutex
	dlq      ap.Producer
	cancel   context.CancelFunc
	done     sync.WaitGroup
	log      *slog.Logger
}

// NewConsumer returns a consumer for cfg that calls h for every message.
// Configuration errors are reported by Start.
func NewConsumer[T any](c *Client, cfg ConsumerConfig, h Handler[T], opts ...ConsumerOption[T]) *Consumer[T] {
	cfg, err := cfg.withDefaults()
	cs := &Consumer[T]{c: c, cfg: cfg, cfgErr: err, handler: h, codec: JSON[T]()}
	for _, o := range opts {
		o(cs)
	}
	return cs
}

// Name returns the component name.
func (cs *Consumer[T]) Name() string { return "pulsar-consumer:" + cs.cfg.Subscription }

// nackBackoff doubles the redelivery delay up to the maximum.
type nackBackoff struct{ min, max time.Duration }

func (b nackBackoff) Next(redeliveries uint32) time.Duration {
	d := b.min
	for range min(redeliveries, 30) {
		if d *= 2; d >= b.max {
			return b.max
		}
	}
	return d
}

// Start subscribes and starts receiving in the background.
func (cs *Consumer[T]) Start(ctx context.Context) error {
	if cs.cfgErr != nil {
		return cs.cfgErr
	}
	typ, err := cs.cfg.subscriptionType()
	if err != nil {
		return err
	}
	cs.log = cs.c.log.With("component", cs.Name())
	pos := ap.SubscriptionPositionEarliest
	if cs.cfg.FromLatest {
		pos = ap.SubscriptionPositionLatest
	}
	o := ap.ConsumerOptions{
		Topics:                      cs.cfg.Topics,
		TopicsPattern:               cs.cfg.TopicsPattern,
		SubscriptionName:            cs.cfg.Subscription,
		Type:                        typ,
		SubscriptionInitialPosition: pos,
		NackBackoffPolicy:           nackBackoff{cs.cfg.NackMinDelay, cs.cfg.NackMaxDelay},
		Schema:                      schemaOf(cs.codec),
		DLQ: &ap.DLQPolicy{
			MaxDeliveries:   cs.cfg.MaxRedeliveries + 1,
			DeadLetterTopic: cs.cfg.DeadLetterTopic,
		},
	}
	if cs.native != nil {
		cs.native(&o)
	}
	if cs.c.cfg.CreateTopics {
		// The client creates the dead-letter producer inside its own
		// redelivery loop, where a missing topic can't be caught.
		if err := cs.c.createTopics(ctx, cs.cfg.DeadLetterTopic); err != nil {
			return err
		}
	}
	var consumer ap.Consumer
	err = cs.c.withTopics(ctx, cs.cfg.Topics, func() (err error) {
		consumer, err = cs.c.c.Subscribe(o)
		return err
	})
	if err != nil {
		return errs.Wrap(err, errs.KindUnavailable, "cannot subscribe %s to %v", cs.cfg.Subscription, cs.cfg.Topics)
	}
	cs.consumer = consumer

	// Messages keep their context until Stop, not until the start context ends.
	rctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	cs.cancel = cancel
	work := make([]chan ap.Message, cs.cfg.Concurrency)
	for i := range work {
		work[i] = make(chan ap.Message, 16)
		cs.done.Add(1)
		go func(ch chan ap.Message) {
			defer cs.done.Done()
			for m := range ch {
				cs.handle(rctx, m)
			}
		}(work[i])
	}
	cs.done.Add(1)
	go func() {
		defer cs.done.Done()
		defer func() {
			for _, ch := range work {
				close(ch)
			}
		}()
		cs.receive(rctx, ctx, work)
	}()
	cs.log.Info("consuming", "topics", cs.cfg.Topics, "pattern", cs.cfg.TopicsPattern, "subscription", cs.cfg.Subscription, "mode", typ)
	return nil
}

// receive reads messages and routes each to a worker chosen by its key, so
// messages with one key are handled in order.
func (cs *Consumer[T]) receive(ctx, startCtx context.Context, work []chan ap.Message) {
	for {
		m, err := cs.consumer.Receive(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			app.Fail(startCtx, fmt.Errorf("pulsar consumer %s: %w", cs.cfg.Subscription, err))
			return
		}
		key := m.Key()
		if key == "" {
			key = m.ID().String()
		}
		h := fnv.New32a()
		_, _ = h.Write([]byte(key))
		select {
		case work[h.Sum32()%uint32(len(work))] <- m:
		case <-ctx.Done():
			return
		}
	}
}

// handle decodes and handles one message, then acks, nacks or dead-letters it.
func (cs *Consumer[T]) handle(ctx context.Context, m ap.Message) {
	props := m.Properties()
	ctx = log.WithContext(meta.WithRequestID(ctx, props[PropRequestID]), cs.log)
	ctx = log.With(ctx, "message_id", m.ID().String(), "topic", baseTopic(m.Topic()))
	ctx, span := startProcess(ctx, m, cs.cfg.Subscription)
	defer span.End()
	err := cs.call(ctx, m)
	if err != nil {
		failSpan(span, err)
	}
	switch {
	case err == nil:
		if err := cs.consumer.Ack(m); err != nil {
			log.Warn(ctx, "ack failed; the message may be redelivered", "err", err)
		}
	case errs.Is(err, errs.KindInvalid):
		cs.deadLetter(ctx, m, err)
	default:
		log.Warn(ctx, "message handling failed; redelivering", "err", err, "redeliveries", m.RedeliveryCount())
		cs.consumer.Nack(m)
	}
}

// call decodes the payload and runs the handler, turning a panic into an error.
func (cs *Consumer[T]) call(ctx context.Context, m ap.Message) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("handler panicked: %v", p)
		}
	}()
	v, err := cs.codec.Decode(m.Payload())
	if err != nil {
		if !errs.Is(err, errs.KindInvalid) {
			err = errs.Wrap(err, errs.KindInvalid, "cannot decode the message")
		}
		return err
	}
	return cs.handler(ctx, fromNative(m, v))
}

// deadLetter sends a poison message to the dead-letter topic and acks it.
// If that fails, the message is nacked and the broker redelivers it.
func (cs *Consumer[T]) deadLetter(ctx context.Context, m ap.Message, cause error) {
	dlq, err := cs.dlqProducer()
	if err != nil {
		log.Error(ctx, "cannot create the dead-letter producer", "topic", cs.cfg.DeadLetterTopic, "err", err)
		cs.consumer.Nack(m)
		return
	}
	props := maps.Clone(m.Properties())
	if props == nil {
		props = map[string]string{}
	}
	props[PropDeadReason] = cause.Error()
	_, err = dlq.Send(ctx, &ap.ProducerMessage{Payload: m.Payload(), Key: m.Key(), Properties: props, EventTime: m.EventTime()})
	if err != nil {
		log.Error(ctx, "dead-lettering failed; redelivering", "err", err)
		cs.consumer.Nack(m)
		return
	}
	log.Warn(ctx, "message dead-lettered", "dead_letter_topic", cs.cfg.DeadLetterTopic, "reason", cause)
	if err := cs.consumer.Ack(m); err != nil {
		log.Warn(ctx, "ack after dead-lettering failed", "err", err)
	}
}

func (cs *Consumer[T]) dlqProducer() (ap.Producer, error) {
	cs.dlqMu.Lock()
	defer cs.dlqMu.Unlock()
	if cs.dlq == nil {
		p, err := cs.c.c.CreateProducer(ap.ProducerOptions{Topic: cs.cfg.DeadLetterTopic, DisableBatching: true})
		if err != nil {
			return nil, err
		}
		cs.dlq = p
	}
	return cs.dlq, nil
}

// Stop stops receiving, lets the messages in hand finish (up to ctx's
// deadline), then closes the subscription.
func (cs *Consumer[T]) Stop(ctx context.Context) error {
	if cs.cancel == nil {
		return nil
	}
	cs.cancel()
	done := make(chan struct{})
	go func() {
		cs.done.Wait()
		close(done)
	}()
	var err error
	select {
	case <-done:
	case <-ctx.Done():
		err = fmt.Errorf("pulsar consumer %s did not stop in time: %w", cs.cfg.Subscription, ctx.Err())
	}
	cs.consumer.Close()
	cs.dlqMu.Lock()
	if cs.dlq != nil {
		cs.dlq.Close()
	}
	cs.dlqMu.Unlock()
	return err
}
