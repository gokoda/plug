// Package events says, in one place, which topic each domain event is
// published to and how it is encoded there:
//
//	events.Module(
//		events.Topic("persistent://acme/payroll/payroll-events",
//			events.Proto(encode, nil),
//			employee.Hired{}, payrun.Approved{}, payrun.Paid{},
//		),
//	)
//
// The Catalog it builds is the service's event.Encoder, event.Decoder and
// event.Router, so the rest of Gokoda follows it without further wiring:
// porm encodes the events of saved aggregates with it, the pulsar
// publisher sends each one to its topic, and pulsar consumers decode
// received messages with it.
//
// A service that consumes another service's topic declares it too, with a
// decode function that turns the wire message into its own event types:
//
//	events.Topic(payrollTopic, events.Proto(nil, decode))
//
// Its handlers then take those types: event.Handle(m, func(ctx, e PayRunPaid) error).
package events

import (
	"errors"
	"fmt"
	"reflect"

	"github.com/gokoda/core/ddd"
	"github.com/gokoda/core/di"
	"github.com/gokoda/core/event"
	"github.com/gokoda/core/gokoda"
)

// ErrSkip, returned by an encode or decode function, drops the event
// without failing: it isn't published, or isn't handled.
var ErrSkip = event.ErrSkip

// HeaderContentType is the message header naming a topic's encoding, for
// consumers in other languages.
const HeaderContentType = "content-type"

// Catalog maps events to topics and encodings. It is safe for concurrent
// use; it never changes after New.
type Catalog struct {
	topics map[string]*topic // by topic name
	routes map[string]*topic // by event name
	names  []string          // topic names, in declaration order
}

// topic is one declared topic.
type topic struct {
	name   string
	codec  Codec
	events map[string]reflect.Type // the listed events' types, by event name
}

// Option declares part of a Catalog; Topic makes one.
type Option func(*Catalog) error

// Topic declares a topic, the codec its messages use, and the events
// published to it. An event can be on one topic only.
//
// A service that only consumes the topic lists no events when its codec
// decodes them itself, as Proto's decode function does; a JSON topic lists
// the events to decode.
func Topic(name string, codec Codec, evs ...ddd.Event) Option {
	return func(c *Catalog) error {
		if name == "" {
			return errors.New("events: a topic needs a name")
		}
		if codec.encode == nil {
			return fmt.Errorf("events: topic %s needs a codec: events.JSON() or events.Proto(…)", name)
		}
		if _, dup := c.topics[name]; dup {
			return fmt.Errorf("events: topic %s is declared twice", name)
		}
		t := &topic{name: name, codec: codec, events: map[string]reflect.Type{}}
		for _, e := range evs {
			if e == nil {
				return fmt.Errorf("events: topic %s lists a nil event", name)
			}
			en := e.EventName()
			if other, dup := c.routes[en]; dup {
				return fmt.Errorf("events: %s is on two topics, %s and %s", en, other.name, name)
			}
			t.events[en] = reflect.TypeOf(e)
			c.routes[en] = t
		}
		c.topics[name] = t
		c.names = append(c.names, name)
		return nil
	}
}

// New builds a catalog from topic declarations.
func New(opts ...Option) (*Catalog, error) {
	c := &Catalog{topics: map[string]*topic{}, routes: map[string]*topic{}}
	for _, o := range opts {
		if err := o(c); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// Module provides the catalog to a gokoda service as its event.Encoder,
// event.Decoder and event.Router.
func Module(opts ...Option) gokoda.Module {
	return gokoda.NewModule("events", func(b *gokoda.Binder) error {
		c, err := New(opts...)
		if err != nil {
			return err
		}
		gokoda.Supply(b, c, di.As[event.Encoder](), di.As[event.Decoder](), di.As[event.Router]())
		return nil
	})
}

// Encode encodes a recorded event with its topic's codec. An event on no
// topic is an error: the catalog is the service's list of what it
// publishes, so an event missing from it is a mistake to fix, not to
// publish anyway.
func (c *Catalog) Encode(env ddd.Envelope) (event.Message, error) {
	t, ok := c.routes[env.Name]
	if !ok {
		return event.Message{}, fmt.Errorf("events: %s is on no topic; list it in its events.Topic", env.Name)
	}
	data, err := t.codec.encode(env.Event)
	if err != nil {
		return event.Message{}, err
	}
	m := event.NewMessage(env, data)
	m.Topic = t.name
	if m.Headers == nil {
		m.Headers = map[string]string{}
	}
	m.Headers[HeaderContentType] = t.codec.contentType
	return m, nil
}

// Decode decodes a received message with its topic's codec: the topic it
// came from, or else the topic its event is listed on. A message from a
// topic the catalog doesn't know decodes to nil, which leaves it to the
// event.Mux's JSON decoding.
func (c *Catalog) Decode(m event.Message) (ddd.Event, error) {
	t, ok := c.topics[m.Topic]
	if !ok {
		t, ok = c.routes[m.Name]
	}
	if !ok {
		return nil, nil
	}
	return t.codec.decode(m.Name, m.Data, t.events)
}

// Route returns the topic the message's event is listed on, or "".
func (c *Catalog) Route(m event.Message) string {
	if t, ok := c.routes[m.Name]; ok {
		return t.name
	}
	return ""
}

// Topics returns the declared topics in order. The pulsar publisher opens
// them all when it starts.
func (c *Catalog) Topics() []string { return append([]string(nil), c.names...) }
