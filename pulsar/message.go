package pulsar

import (
	"context"
	"maps"
	"strings"
	"time"

	ap "github.com/apache/pulsar-client-go/pulsar"

	"github.com/gokoda/core/meta"
)

// Message properties set and read by this package.
const (
	PropRequestID  = "x-request-id"  // the request that produced the message (core/meta)
	PropEventID    = "event-id"      // core/event.Message.ID, for consumer-side deduplication
	PropEventName  = "event-name"    // core/event.Message.Name, for routing
	PropDeadReason = "x-dead-reason" // why a message was dead-lettered
)

// Message is a message with a decoded value.
type Message[T any] struct {
	ID         string            // the Pulsar message ID (set on consume)
	Key        string            // ordering key: messages with one key are handled in order
	Topic      string            // set on consume, without any partition suffix
	Value      T                 // the decoded payload
	Properties map[string]string // application properties
	EventTime  time.Time         // when the event happened (set to now on send if zero)
	// DeliverAt delays delivery until this time (send only). Pulsar delays
	// messages for shared and key_shared subscriptions; exclusive and
	// failover subscriptions receive them at once.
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

// fromNative builds a Message from a received Pulsar message.
func fromNative[T any](m ap.Message, v T) Message[T] {
	return Message[T]{
		ID:           m.ID().String(),
		Key:          m.Key(),
		Topic:        baseTopic(m.Topic()),
		Value:        v,
		Properties:   m.Properties(),
		EventTime:    m.EventTime(),
		Redeliveries: int(m.RedeliveryCount()),
	}
}

// baseTopic strips the partition suffix: ".../payslips-partition-3" → ".../payslips".
func baseTopic(topic string) string {
	if i := strings.LastIndex(topic, "-partition-"); i > 0 {
		return topic[:i]
	}
	return topic
}
