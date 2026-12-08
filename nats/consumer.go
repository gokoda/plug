package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strconv"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/trace"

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
	Topics []string // several topics

	// Subscription is required. Consumers sharing a subscription share the
	// work; for a broadcast consumer it is only a name prefix.
	Subscription string

	// Broadcast gives this consumer every message of its topics, instead of
	// sharing them with the other consumers of the subscription: each
	// replica gets its own copy, as an in-memory cache needs for
	// invalidation. A broadcast consumer starts at new messages, and a
	// message whose handler fails, or whose payload doesn't decode, is
	// logged and dropped: it is never retried or dead-lettered.
	// MaxRedeliveries, DeadLetterTopic, the Nack delays and FromLatest don't
	// apply. See "Broadcast consumers" in the package documentation.
	Broadcast bool
	// InactiveThreshold is how long the server keeps a broadcast consumer
	// whose replica stopped asking for messages, because it died or was
	// redeployed, before removing it (default 1m).
	InactiveThreshold time.Duration

	// Concurrency is how many messages one consumer handles at once
	// (default 1), across partitions; a partition's messages are always
	// handled one at a time. A broadcast consumer handles each topic's
	// messages one at a time.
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
	if len(c.Topics) == 0 {
		return c, errs.Invalid("nats consumer: a topic is required")
	}
	if c.Subscription == "" {
		return c, errs.Invalid("nats consumer: a subscription is required")
	}
	if err := checkToken(c.Subscription, "subscription", c.Topics[0]); err != nil {
		return c, err
	}
	if c.Concurrency <= 0 {
		c.Concurrency = 1
	}
	if c.Broadcast {
		if c.InactiveThreshold <= 0 {
			c.InactiveThreshold = time.Minute
		}
		return c, nil
	}
	if c.MaxRedeliveries == 0 {
		c.MaxRedeliveries = 10
	}
	if c.DeadLetterTopic == "" {
		c.DeadLetterTopic = c.Topics[0] + "-" + c.Subscription + "-DLQ"
	}
	if c.NackMinDelay <= 0 {
		c.NackMinDelay = time.Second
	}
	if c.NackMaxDelay < c.NackMinDelay {
		c.NackMaxDelay = max(time.Minute, c.NackMinDelay)
	}
	return c, nil
}

// ConsumerOption configures a Consumer.
type ConsumerOption[T any] func(*Consumer[T])

// WithConsumerCodec sets how payloads are decoded (default JSON).
func WithConsumerCodec[T any](c Codec[T]) ConsumerOption[T] {
	return func(cs *Consumer[T]) { cs.codec = c }
}

// WithConsumerConfig adjusts the native JetStream consumer config of each
// partition before it is created. Raising MaxAckPending gives up per-key
// ordering. It doesn't apply to broadcast consumers.
func WithConsumerConfig[T any](fn func(*jetstream.ConsumerConfig)) ConsumerOption[T] {
	return func(cs *Consumer[T]) { cs.native = fn }
}

// ackWait is how long JetStream waits for an acknowledgement before
// redelivering. Handlers may take longer: the consumer tells JetStream the
// message is still in progress every ackWait/3.
const ackWait = 30 * time.Second

// Consumer receives messages and passes them to a handler. It is an
// app.Component: Start creates the durable consumers (failing start-up if it
// can't), and Stop lets the messages in hand finish.
type Consumer[T any] struct {
	c       *Client
	cfg     ConsumerConfig
	cfgErr  error
	handler Handler[T]
	codec   Codec[T]
	native  func(*jetstream.ConsumerConfig)

	name    string        // Subscription, with a random suffix for a broadcast consumer
	slots   chan struct{} // Concurrency
	iters   []jetstream.MessagesContext
	readers []*reader // a broadcast consumer's, one per topic
	cancel  context.CancelFunc
	done    sync.WaitGroup
	log     *slog.Logger
}

// NewConsumer returns a consumer for cfg that calls h for every message.
// Configuration errors are reported by Start.
func NewConsumer[T any](c *Client, cfg ConsumerConfig, h Handler[T], opts ...ConsumerOption[T]) *Consumer[T] {
	cfg, err := cfg.withDefaults()
	cs := &Consumer[T]{c: c, cfg: cfg, cfgErr: err, handler: h, codec: JSON[T](), name: cfg.Subscription}
	if cfg.Broadcast {
		cs.name = cfg.Subscription + "-" + randomSuffix()
	}
	for _, o := range opts {
		o(cs)
	}
	return cs
}

// Name returns the component name: "nats-consumer:<subscription>", with
// a random suffix for a broadcast consumer.
func (cs *Consumer[T]) Name() string { return "nats-consumer:" + cs.name }

// backoff is the redelivery delay after a message failed redeliveries
// times before: NackMinDelay, doubling up to NackMaxDelay.
func backoff(minDelay, maxDelay time.Duration, redeliveries int) time.Duration {
	d := minDelay
	for range min(redeliveries, 30) {
		if d *= 2; d >= maxDelay {
			return maxDelay
		}
	}
	return d
}

// durableName names a partition's JetStream consumer:
// <subscription>_<topic name>_<partition>.
func durableName(subscription string, r route, partition int) string {
	return subscription + "_" + r.durable + "_" + strconv.Itoa(partition)
}

// Start creates a durable pull consumer per topic partition and starts
// receiving in the background.
func (cs *Consumer[T]) Start(ctx context.Context) error {
	if cs.cfgErr != nil {
		return cs.cfgErr
	}
	cs.log = cs.c.log.With("component", cs.Name())
	if cs.cfg.Broadcast {
		return cs.startBroadcast(ctx)
	}
	if _, err := cs.c.resolve(ctx, cs.cfg.DeadLetterTopic); err != nil {
		return err
	}
	policy := jetstream.DeliverAllPolicy
	if cs.cfg.FromLatest {
		policy = jetstream.DeliverNewPolicy
	}
	rctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	cs.cancel = cancel
	cs.slots = make(chan struct{}, cs.cfg.Concurrency)
	for _, topic := range cs.cfg.Topics {
		r, err := cs.c.resolve(ctx, topic)
		if err != nil {
			cs.abort()
			return err
		}
		for p := range r.partitions {
			cc := jetstream.ConsumerConfig{
				Durable:       durableName(cs.cfg.Subscription, r.route, p),
				Description:   fmt.Sprintf("gokoda: %s on %s, partition %d", cs.cfg.Subscription, topic, p),
				FilterSubject: r.subject(p),
				DeliverPolicy: policy,
				AckPolicy:     jetstream.AckExplicitPolicy,
				AckWait:       ackWait,
				MaxDeliver:    -1, // the consumer dead-letters after MaxRedeliveries itself
				// One message in flight per partition keeps each key in order,
				// whichever replica takes it.
				MaxAckPending: 1,
			}
			if cs.native != nil {
				cs.native(&cc)
			}
			jc, err := cs.c.js.CreateOrUpdateConsumer(ctx, r.stream, cc)
			if err != nil {
				cs.abort()
				return errs.Wrap(err, errs.KindUnavailable, "cannot create nats consumer %s on %s", cc.Durable, r.stream)
			}
			it, err := jc.Messages(jetstream.PullMaxMessages(1))
			if err != nil {
				cs.abort()
				return errs.Wrap(err, errs.KindUnavailable, "cannot receive from nats consumer %s", cc.Durable)
			}
			cs.iters = append(cs.iters, it)
			cs.done.Add(1)
			go func() {
				defer cs.done.Done()
				cs.receive(rctx, r, it)
			}()
		}
	}
	cs.log.Info("consuming", "topics", cs.cfg.Topics, "subscription", cs.cfg.Subscription, "concurrency", cs.cfg.Concurrency)
	return nil
}

// abort undoes a partial Start.
func (cs *Consumer[T]) abort() {
	cs.cancel()
	for _, it := range cs.iters {
		it.Stop()
	}
	for _, r := range cs.readers {
		r.stop()
	}
	cs.done.Wait()
	cs.removeReaders(context.Background())
	cs.iters, cs.readers = nil, nil
}

// receive handles one partition's messages, one at a time.
func (cs *Consumer[T]) receive(ctx context.Context, r *resolved, it jetstream.MessagesContext) {
	for {
		m, err := it.Next()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, jetstream.ErrMsgIteratorClosed) {
				return
			}
			// Missed heartbeats and reconnects: the iterator recovers by itself.
			cs.log.Debug("receiving paused", "topic", r.topic, "err", err)
			continue
		}
		select {
		case cs.slots <- struct{}{}:
		case <-ctx.Done():
			return // not acknowledged: JetStream redelivers it after AckWait
		}
		cs.handle(ctx, r, m)
		<-cs.slots
	}
}

// handle decodes and handles one message, then acks, redelivers or
// dead-letters it.
func (cs *Consumer[T]) handle(ctx context.Context, r *resolved, m jetstream.Msg) {
	md, err := m.Metadata()
	if err != nil {
		cs.log.Error("message without metadata; terminating it", "err", err)
		_ = m.Term()
		return
	}
	ctx, span, msg := cs.begin(ctx, r, m, md)
	defer span.End()
	key, props, at, redeliveries := msg.Key, msg.Properties, msg.EventTime, msg.Redeliveries

	stop := keepAlive(m)
	err = cs.call(ctx, m.Data(), msg)
	stop()
	if err != nil {
		failSpan(span, err)
	}
	switch decide(err, redeliveries, cs.cfg.MaxRedeliveries) {
	case ack:
		if err := m.Ack(); err != nil {
			log.Warn(ctx, "ack failed; the message may be redelivered", "err", err)
		}
	case deadLetter:
		if !errs.Is(err, errs.KindInvalid) {
			err = fmt.Errorf("failed after %d redeliveries: %w", redeliveries, err)
		}
		cs.sendToDeadLetter(ctx, m, key, props, at, err, redeliveries)
	case redeliver:
		delay := backoff(cs.cfg.NackMinDelay, cs.cfg.NackMaxDelay, redeliveries)
		log.Warn(ctx, "message handling failed; redelivering", "err", err, "redeliveries", redeliveries, "in", delay)
		if err := m.NakWithDelay(delay); err != nil {
			log.Warn(ctx, "nak failed; the message is redelivered after the ack wait", "err", err)
		}
	}
}

// begin reads a received message's headers into a Message (without its
// value) and starts its span, with the request ID and message in the
// context's logger.
func (cs *Consumer[T]) begin(ctx context.Context, r *resolved, m jetstream.Msg, md *jetstream.MsgMetadata) (context.Context, trace.Span, Message[T]) {
	props, key, at := fromHeader(m.Headers())
	id := md.Stream + ":" + strconv.FormatUint(md.Sequence.Stream, 10)
	redeliveries := int(md.NumDelivered) - 1
	ctx = log.WithContext(meta.WithRequestID(ctx, props[PropRequestID]), cs.log)
	ctx = log.With(ctx, "message_id", id, "topic", r.topic)
	ctx, span := startProcess(ctx, props, r.topic, cs.name, id, redeliveries)
	return ctx, span, Message[T]{ID: id, Key: key, Topic: r.topic, Properties: props, EventTime: at, Redeliveries: redeliveries}
}

// outcome is what happens to a handled message.
type outcome int

const (
	ack outcome = iota
	redeliver
	deadLetter
)

// decide applies the result table: nil acks; an invalid message, or one
// that failed MaxRedeliveries times already, is dead-lettered; anything
// else is redelivered.
func decide(err error, redeliveries int, maxRedeliveries uint32) outcome {
	switch {
	case err == nil:
		return ack
	case errs.Is(err, errs.KindInvalid) || redeliveries >= int(maxRedeliveries):
		return deadLetter
	default:
		return redeliver
	}
}

// keepAlive tells JetStream the message is still being handled, so a slow
// handler isn't mistaken for a lost one; the returned func stops it.
func keepAlive(m jetstream.Msg) (stop func()) {
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(ackWait / 3)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				_ = m.InProgress()
			case <-done:
				return
			}
		}
	}()
	return func() { close(done) }
}

// call decodes the payload and runs the handler, turning a panic into an error.
func (cs *Consumer[T]) call(ctx context.Context, data []byte, msg Message[T]) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("handler panicked: %v", p)
		}
	}()
	v, err := cs.codec.Decode(data)
	if err != nil {
		if !errs.Is(err, errs.KindInvalid) {
			err = errs.Wrap(err, errs.KindInvalid, "cannot decode the message")
		}
		return err
	}
	msg.Value = v
	return cs.handler(ctx, msg)
}

// sendToDeadLetter sends a poison message to the dead-letter topic and terminates
// it, so it is never redelivered. If that send fails, the message is
// redelivered after the backoff and tried again.
func (cs *Consumer[T]) sendToDeadLetter(ctx context.Context, m jetstream.Msg, key string, props map[string]string, at time.Time, cause error, redeliveries int) {
	dead := maps.Clone(props)
	dead[PropDeadReason] = cause.Error()
	md, _ := m.Metadata()
	// The original's position as the ID: a retried dead-lettering is stored once.
	id := "dead:" + md.Stream + ":" + strconv.FormatUint(md.Sequence.Stream, 10)
	if err := cs.c.publish(ctx, cs.cfg.DeadLetterTopic, key, id, m.Data(), dead, at, time.Time{}); err != nil {
		log.Error(ctx, "dead-lettering failed; redelivering", "err", err)
		_ = m.NakWithDelay(backoff(cs.cfg.NackMinDelay, cs.cfg.NackMaxDelay, redeliveries))
		return
	}
	log.Warn(ctx, "message dead-lettered", "dead_letter_topic", cs.cfg.DeadLetterTopic, "reason", cause)
	if err := m.Term(); err != nil {
		log.Warn(ctx, "terminating after dead-lettering failed", "err", err)
	}
}

// Stop stops receiving and lets the messages in hand finish, up to ctx's
// deadline. The durable consumers stay on the server, so the subscription
// resumes where it left off; a broadcast consumer's are removed.
func (cs *Consumer[T]) Stop(ctx context.Context) error {
	if cs.cancel == nil {
		return nil
	}
	cs.cancel()
	for _, it := range cs.iters {
		it.Stop()
	}
	for _, r := range cs.readers {
		r.stop()
	}
	done := make(chan struct{})
	go func() {
		cs.done.Wait()
		close(done)
	}()
	select {
	case <-done:
		cs.removeReaders(ctx)
		return nil
	case <-ctx.Done():
		return fmt.Errorf("nats consumer %s did not stop in time: %w", cs.name, ctx.Err())
	}
}
