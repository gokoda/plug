package events

import (
	"encoding/json"
	"fmt"
	"reflect"

	"google.golang.org/protobuf/proto"

	"github.com/gokoda/core/ddd"
)

// Codec is how a topic's events are written: JSON or Proto.
type Codec struct {
	contentType string
	encode      func(e ddd.Event) ([]byte, error)
	// decode gets the topic's listed event types, by event name.
	decode func(name string, data []byte, types map[string]reflect.Type) (ddd.Event, error)
}

// JSON writes each event as its own JSON document. Decoding needs the
// event types listed in the Topic; messages for other events decode to
// nil and are handled as without a catalog.
func JSON() Codec {
	return Codec{
		contentType: "application/json",
		encode:      func(e ddd.Event) ([]byte, error) { return json.Marshal(e) },
		decode: func(name string, data []byte, types map[string]reflect.Type) (ddd.Event, error) {
			t, ok := types[name]
			if !ok {
				return nil, nil
			}
			// Decode into the type as listed, a struct or a pointer to one.
			ptr := t.Kind() == reflect.Pointer
			if ptr {
				t = t.Elem()
			}
			v := reflect.New(t)
			if err := json.Unmarshal(data, v.Interface()); err != nil {
				return nil, err
			}
			if !ptr {
				v = v.Elem()
			}
			return v.Interface().(ddd.Event), nil
		},
	}
}

// Proto writes every event of a topic as one protobuf message type M,
// usually an envelope with a oneof of the topic's events. encode turns a
// domain event into M; decode turns a received M into the consumer's own
// event. Either may be nil on a side that doesn't need it: the publisher
// passes nil for decode, consumers nil for encode.
//
// Returning ErrSkip, or a nil message or event, drops the event: encode
// for events a newer version added, decode for oneof cases the consumer
// doesn't handle.
func Proto[M proto.Message](encode func(e ddd.Event) (M, error), decode func(m M) (ddd.Event, error)) Codec {
	msgType := reflect.TypeFor[M]()
	return Codec{
		contentType: "application/x-protobuf",
		encode: func(e ddd.Event) ([]byte, error) {
			if encode == nil {
				return nil, fmt.Errorf("events: %s can't be encoded: its topic's Proto has no encode function", e.EventName())
			}
			m, err := encode(e)
			if err != nil {
				return nil, err
			}
			if isNil(m) {
				return nil, ErrSkip
			}
			return proto.Marshal(m)
		},
		decode: func(name string, data []byte, _ map[string]reflect.Type) (ddd.Event, error) {
			if decode == nil {
				return nil, fmt.Errorf("events: %s can't be decoded: its topic's Proto has no decode function", name)
			}
			m := reflect.New(msgType.Elem()).Interface().(M)
			if err := proto.Unmarshal(data, m); err != nil {
				return nil, err
			}
			e, err := decode(m)
			if err == nil && e == nil {
				return nil, ErrSkip
			}
			return e, err
		},
	}
}

// isNil reports whether a protobuf message is a nil pointer.
func isNil(m proto.Message) bool {
	v := reflect.ValueOf(m)
	return !v.IsValid() || (v.Kind() == reflect.Pointer && v.IsNil())
}
