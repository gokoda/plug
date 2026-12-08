package nats

import (
	"context"
	"maps"
	"strings"
	"time"

	natsgo "github.com/nats-io/nats.go"

	"github.com/gokoda/core/meta"
)

// Message headers set and read by this package. The names match
// plug/pulsar's properties, so the two brokers carry the same metadata.
const (
	PropRequestID  = "x-request-id"  // the request that produced the message (core/meta)
	PropEventID    = "event-id"      // core/event.Message.ID, for consumer-side deduplication
	PropEventName  = "event-name"    // core/event.Message.Name, for routing
	PropDeadReason = "x-dead-reason" // why a message was dead-lettered

	// NATS has no message key or event time of its own; they travel as
	// headers and come back as Message.Key and Message.EventTime.
	PropKey       = "x-key"
	PropEventTime = "x-event-time" // RFC 3339 with nanoseconds
)

// Message is a message with a decoded value.
type Message[T any] struct {
	ID         string            // on send: the deduplication ID (default: a new one); on consume: "<stream>:<sequence>"
	Key        string            // ordering key: messages with one key are handled in order
	Topic      string            // the Gokoda topic name (set on consume)
	Value      T                 // the decoded payload
	Properties map[string]string // application headers
	EventTime  time.Time         // when the event happened (set to now on send if zero)
	// DeliverAt delays delivery until this time, to the second (send only).
	// It needs NATS 2.12 or later; see the package documentation.
	DeliverAt    time.Time
	Redeliveries int // how many times this message was delivered before
}

// outProperties copies props and adds the request ID from ctx.
func outProperties(ctx context.Context, props map[string]string) map[string]string {
	out := maps.Clone(props)
	if out == nil {
		out = map[string]string{}
	}
	if id := meta.RequestID(ctx); id != "" && out[PropRequestID] == "" {
		out[PropRequestID] = id
	}
	return out
}

// toHeader writes the properties, key and event time as NATS headers.
func toHeader(props map[string]string, key string, at time.Time) natsgo.Header {
	h := natsgo.Header{}
	for k, v := range props {
		h.Set(k, v)
	}
	if key != "" {
		h.Set(PropKey, key)
	}
	h.Set(PropEventTime, at.UTC().Format(time.RFC3339Nano))
	return h
}

// fromHeader reads back what toHeader wrote. Headers NATS itself sets
// (Nats-…) are left out of the properties.
func fromHeader(h natsgo.Header) (props map[string]string, key string, at time.Time) {
	props = map[string]string{}
	for k, vs := range h {
		if len(vs) == 0 || strings.HasPrefix(k, "Nats-") {
			continue
		}
		switch k {
		case PropKey:
			key = vs[0]
		case PropEventTime:
			at, _ = time.Parse(time.RFC3339Nano, vs[0])
		default:
			props[k] = vs[0]
		}
	}
	return props, key, at
}
