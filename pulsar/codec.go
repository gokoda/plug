package pulsar

import (
	"encoding/json"
	"reflect"

	"google.golang.org/protobuf/proto"

	"github.com/gokoda/core/errs"
)

// Codec turns values into message payloads and back. A Decode error marks
// the message as poison: it is dead-lettered, not retried.
type Codec[T any] interface {
	Encode(v T) ([]byte, error)
	Decode(data []byte) (T, error)
}

// JSON encodes values as JSON. It is the default codec.
func JSON[T any]() Codec[T] { return jsonCodec[T]{} }

type jsonCodec[T any] struct{}

func (jsonCodec[T]) Encode(v T) ([]byte, error) { return json.Marshal(v) }

func (jsonCodec[T]) Decode(data []byte) (T, error) {
	var v T
	if err := json.Unmarshal(data, &v); err != nil {
		return v, errs.Wrap(err, errs.KindInvalid, "message is not valid JSON for %T", v)
	}
	return v, nil
}

// Proto encodes protobuf messages in the binary wire format. T is the
// generated pointer type, such as *payrollpb.PayslipIssued.
func Proto[T proto.Message]() Codec[T] { return protoCodec[T]{} }

type protoCodec[T proto.Message] struct{}

func (protoCodec[T]) Encode(v T) ([]byte, error) { return proto.Marshal(v) }

func (protoCodec[T]) Decode(data []byte) (T, error) {
	var zero T
	m := reflect.New(reflect.TypeFor[T]().Elem()).Interface().(T)
	if err := proto.Unmarshal(data, m); err != nil {
		return zero, errs.Wrap(err, errs.KindInvalid, "message is not a valid %T", zero)
	}
	return m, nil
}

// Raw passes payloads through as bytes.
func Raw() Codec[[]byte] { return rawCodec{} }

type rawCodec struct{}

func (rawCodec) Encode(v []byte) ([]byte, error)    { return v, nil }
func (rawCodec) Decode(data []byte) ([]byte, error) { return data, nil }

// String encodes strings as UTF-8 bytes.
func String() Codec[string] { return stringCodec{} }

type stringCodec struct{}

func (stringCodec) Encode(v string) ([]byte, error)    { return []byte(v), nil }
func (stringCodec) Decode(data []byte) (string, error) { return string(data), nil }
