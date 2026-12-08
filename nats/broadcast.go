package nats

import (
	"context"
	"crypto/rand"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/log"
)

// randomSuffix tells apart the broadcast consumers of one subscription.
func randomSuffix() string { return strings.ToLower(rand.Text()[:8]) }

// errReaderStopped reports that a reader was stopped while it was opening.
var errReaderStopped = errors.New("nats: broadcast reader stopped")

// reader reads every partition of one topic for a broadcast consumer,
// through an ordered consumer: ephemeral, in memory, without
// acknowledgements, and recreated by nats.go where it left off when the
// connection comes back, heartbeats stop or the server deletes it. If
// nats.go gives up on it, the consumer opens a new one (see reopen).
type reader struct {
	r      *resolved
	prefix string // server-side names: <prefix>_<generation>_<serial>
	gen    int    // how many ordered consumers this reader has opened
	next   uint64 // the stream sequence to resume from; only the read goroutine changes it once started

	mu      sync.Mutex
	oc      jetstream.Consumer
	it      jetstream.MessagesContext
	stopped bool
}

// open creates an ordered consumer starting at rd.next.
func (rd *reader) open(ctx context.Context, js jetstream.JetStream, threshold time.Duration) error {
	rd.gen++
	oc, err := js.OrderedConsumer(ctx, rd.r.stream, jetstream.OrderedConsumerConfig{
		// Every partition (<base>.<n>), but not scheduled messages (<base>.scheduled.<id>).
		FilterSubjects:    []string{rd.r.base + ".*"},
		DeliverPolicy:     jetstream.DeliverByStartSequencePolicy,
		OptStartSeq:       rd.next,
		InactiveThreshold: threshold,
		NamePrefix:        rd.prefix + "_" + strconv.Itoa(rd.gen),
	})
	if err != nil {
		return err
	}
	it, err := oc.Messages()
	if err != nil {
		deleteConsumer(ctx, js, rd.r.stream, oc)
		return err
	}
	rd.mu.Lock()
	defer rd.mu.Unlock()
	if rd.stopped {
		it.Stop()
		deleteConsumer(ctx, js, rd.r.stream, oc)
		return errReaderStopped
	}
	rd.oc, rd.it = oc, it
	return nil
}

func (rd *reader) iter() jetstream.MessagesContext {
	rd.mu.Lock()
	defer rd.mu.Unlock()
	return rd.it
}

func (rd *reader) consumer() jetstream.Consumer {
	rd.mu.Lock()
	defer rd.mu.Unlock()
	return rd.oc
}

// stop ends the current iterator, and any opened afterwards.
func (rd *reader) stop() {
	rd.mu.Lock()
	defer rd.mu.Unlock()
	rd.stopped = true
	if rd.it != nil {
		rd.it.Stop()
	}
}

// deleteConsumer removes an ordered consumer's current server-side
// consumer, best effort: the inactive threshold removes it otherwise.
func deleteConsumer(ctx context.Context, js jetstream.JetStream, stream string, oc jetstream.Consumer) {
	if oc == nil {
		return
	}
	info := oc.CachedInfo()
	if info == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = js.DeleteConsumer(ctx, stream, info.Name)
}

// startBroadcast opens a reader per topic, each starting after the
// stream's last message, and starts receiving in the background.
func (cs *Consumer[T]) startBroadcast(ctx context.Context) error {
	rctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	cs.cancel = cancel
	cs.slots = make(chan struct{}, cs.cfg.Concurrency)
	for _, topic := range cs.cfg.Topics {
		r, err := cs.c.resolve(ctx, topic)
		if err != nil {
			cs.abort()
			return err
		}
		s, err := cs.c.js.Stream(ctx, r.stream)
		if err != nil {
			cs.abort()
			return errs.Wrap(err, errs.KindUnavailable, "cannot read nats stream %s", r.stream)
		}
		rd := &reader{r: r, prefix: cs.name + "_" + r.durable, next: s.CachedInfo().State.LastSeq + 1}
		if err := rd.open(ctx, cs.c.js, cs.cfg.InactiveThreshold); err != nil {
			cs.abort()
			return errs.Wrap(err, errs.KindUnavailable, "cannot create a nats broadcast consumer on %s", r.stream)
		}
		cs.readers = append(cs.readers, rd)
		cs.done.Add(1)
		go func() {
			defer cs.done.Done()
			cs.read(rctx, rd)
		}()
	}
	cs.log.Info("consuming every message", "topics", cs.cfg.Topics, "subscription", cs.cfg.Subscription,
		"inactive_threshold", cs.cfg.InactiveThreshold)
	return nil
}

// read handles one topic's messages, one at a time.
func (cs *Consumer[T]) read(ctx context.Context, rd *reader) {
	for {
		m, err := rd.iter().Next()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if errors.Is(err, jetstream.ErrMsgIteratorClosed) {
				if !cs.reopen(ctx, rd) {
					return
				}
				continue
			}
			// Missed heartbeats and reconnects: the ordered consumer recovers by itself.
			cs.log.Debug("receiving paused", "topic", rd.r.topic, "err", err)
			if !sleep(ctx, 100*time.Millisecond) {
				return
			}
			continue
		}
		md, err := m.Metadata()
		if err != nil {
			cs.log.Error("message without metadata; dropping it", "topic", rd.r.topic, "err", err)
			continue
		}
		rd.next = md.Sequence.Stream + 1
		select {
		case cs.slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		cs.handleBroadcast(ctx, rd.r, m, md)
		<-cs.slots
	}
}

// reopen replaces an ordered consumer that nats.go gave up on (a reset that
// failed after the connection came back, say) with a new one starting after
// the last message received, retrying with backoff until it works or the
// consumer stops. It reports whether reading can go on.
func (cs *Consumer[T]) reopen(ctx context.Context, rd *reader) bool {
	old := rd.consumer()
	for attempt := 0; ; attempt++ {
		if cs.c.nc.IsClosed() {
			return false // for good: the client fails the app
		}
		err := rd.open(ctx, cs.c.js, cs.cfg.InactiveThreshold)
		if err == nil {
			cs.log.Info("recreated the broadcast consumer", "topic", rd.r.topic, "from_sequence", rd.next)
			go deleteConsumer(context.Background(), cs.c.js, rd.r.stream, old)
			return true
		}
		if errors.Is(err, errReaderStopped) {
			return false
		}
		delay := backoff(time.Second, 30*time.Second, attempt)
		cs.log.Warn("cannot recreate the broadcast consumer; retrying", "topic", rd.r.topic, "err", err, "in", delay)
		if !sleep(ctx, delay) {
			return false
		}
	}
}

// sleep waits for d, or reports false if ctx ends first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// handleBroadcast decodes and handles one message. There is nothing to
// acknowledge: a failure is logged and the message dropped.
func (cs *Consumer[T]) handleBroadcast(ctx context.Context, r *resolved, m jetstream.Msg, md *jetstream.MsgMetadata) {
	ctx, span, msg := cs.begin(ctx, r, m, md)
	defer span.End()
	if err := cs.call(ctx, m.Data(), msg); err != nil {
		failSpan(span, err)
		log.Warn(ctx, "broadcast message handling failed; dropping it", "err", err)
	}
}

// removeReaders deletes a broadcast consumer's server-side consumers.
func (cs *Consumer[T]) removeReaders(ctx context.Context) {
	for _, rd := range cs.readers {
		deleteConsumer(ctx, cs.c.js, rd.r.stream, rd.consumer())
	}
}
