package pulsar

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"

	ap "github.com/apache/pulsar-client-go/pulsar"
	"google.golang.org/protobuf/proto"
)

// SchemaCodec is a Codec that also registers a schema with Pulsar's schema
// registry. Producers and consumers created with one pass the schema to the
// broker, which stores it per topic and rejects producers and consumers whose
// schema isn't compatible under the namespace's compatibility strategy.
type SchemaCodec[T any] interface {
	Codec[T]
	Schema() ap.Schema
}

// JSONSchema encodes values as JSON, like JSON, and registers an Avro schema
// derived from T's fields (following encoding/json names, omitempty and
// embedding), so the broker can check producers and consumers of the topic
// agree. It panics if T can't be described (channels, functions, maps with
// non-string keys).
func JSONSchema[T any]() SchemaCodec[T] {
	def, err := avroSchema(reflect.TypeFor[T]())
	if err != nil {
		panic(fmt.Sprintf("pulsar.JSONSchema[%s]: %v", reflect.TypeFor[T](), err))
	}
	return jsonSchemaCodec[T]{schema: ap.NewJSONSchema(def, nil), def: def}
}

type jsonSchemaCodec[T any] struct {
	jsonCodec[T]
	schema ap.Schema
	def    string
}

func (c jsonSchemaCodec[T]) Schema() ap.Schema { return c.schema }

// ProtoSchema encodes protobuf messages like Proto, and registers the
// message's descriptor as a native protobuf schema.
func ProtoSchema[T proto.Message]() SchemaCodec[T] {
	m := reflect.New(reflect.TypeFor[T]().Elem()).Interface().(T)
	return protoSchemaCodec[T]{schema: ap.NewProtoNativeSchemaWithMessage(m, nil)}
}

type protoSchemaCodec[T proto.Message] struct {
	protoCodec[T]
	schema ap.Schema
}

func (c protoSchemaCodec[T]) Schema() ap.Schema { return c.schema }

// schemaOf returns the Pulsar schema of a codec, or nil.
func schemaOf(codec any) ap.Schema {
	if sc, ok := codec.(interface{ Schema() ap.Schema }); ok {
		return sc.Schema()
	}
	return nil
}

// avroSchema describes the JSON encoding of t as an Avro schema, the format
// Pulsar's JSON schema type uses.
func avroSchema(t reflect.Type) (string, error) {
	g := avroGen{seen: map[reflect.Type]bool{}}
	s, err := g.of(t)
	if err != nil {
		return "", err
	}
	b, err := json.Marshal(s)
	return string(b), err
}

type avroGen struct{ seen map[reflect.Type]bool }

var (
	timeType = reflect.TypeFor[time.Time]()
	rawType  = reflect.TypeFor[json.RawMessage]()
	textType = reflect.TypeFor[interface{ MarshalText() ([]byte, error) }]()
)

func (g avroGen) of(t reflect.Type) (any, error) {
	switch {
	case t == timeType, t.Implements(textType) && t.Kind() != reflect.Struct:
		return "string", nil // RFC 3339 text, or any text-marshaled value
	case t == rawType:
		return "string", nil
	}
	switch t.Kind() {
	case reflect.Pointer:
		inner, err := g.of(t.Elem())
		if err != nil {
			return nil, err
		}
		return []any{"null", inner}, nil
	case reflect.String:
		return "string", nil
	case reflect.Bool:
		return "boolean", nil
	case reflect.Int8, reflect.Int16, reflect.Int32, reflect.Uint8, reflect.Uint16:
		return "int", nil
	case reflect.Int, reflect.Int64, reflect.Uint, reflect.Uint32, reflect.Uint64:
		return "long", nil
	case reflect.Float32:
		return "float", nil
	case reflect.Float64:
		return "double", nil
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			return "string", nil // encoding/json writes []byte as base64 text
		}
		items, err := g.of(t.Elem())
		if err != nil {
			return nil, err
		}
		return []any{"null", map[string]any{"type": "array", "items": items}}, nil
	case reflect.Map:
		if t.Key().Kind() != reflect.String {
			return nil, fmt.Errorf("map key %s: Avro maps need string keys", t.Key())
		}
		values, err := g.of(t.Elem())
		if err != nil {
			return nil, err
		}
		return []any{"null", map[string]any{"type": "map", "values": values}}, nil
	case reflect.Struct:
		return g.record(t)
	case reflect.Interface:
		return "string", nil // free-form: described loosely
	default:
		return nil, fmt.Errorf("type %s has no JSON schema", t)
	}
}

func (g avroGen) record(t reflect.Type) (any, error) {
	name := t.Name()
	if name == "" {
		name = "Anonymous"
	}
	if g.seen[t] {
		return name, nil // recursive type: refer to it by name
	}
	g.seen[t] = true
	fields, err := g.fields(t)
	if err != nil {
		return nil, err
	}
	rec := map[string]any{"type": "record", "name": name, "fields": fields}
	if pkg := t.PkgPath(); pkg != "" {
		rec["namespace"] = strings.NewReplacer("/", ".", "-", "_").Replace(pkg)
	}
	return rec, nil
}

// fields lists t's JSON fields, flattening embedded structs as encoding/json does.
func (g avroGen) fields(t reflect.Type) ([]any, error) {
	var out []any
	for i := range t.NumField() {
		f := t.Field(i)
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, opts, _ := strings.Cut(tag, ",")
		if f.Anonymous && name == "" {
			ft := f.Type
			if ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if ft.Kind() == reflect.Struct {
				inner, err := g.fields(ft)
				if err != nil {
					return nil, err
				}
				out = append(out, inner...)
				continue
			}
		}
		if !f.IsExported() {
			continue
		}
		if name == "" {
			name = f.Name
		}
		typ, err := g.of(f.Type)
		if err != nil {
			return nil, fmt.Errorf("field %s.%s: %w", t, f.Name, err)
		}
		field := map[string]any{"name": name, "type": typ}
		if strings.Contains(opts, "omitempty") || isNullable(typ) {
			if !isNullable(typ) {
				typ = []any{"null", typ}
			}
			field["type"], field["default"] = typ, nil
		}
		out = append(out, field)
	}
	return out, nil
}

func isNullable(typ any) bool {
	u, ok := typ.([]any)
	return ok && len(u) > 0 && u[0] == "null"
}
