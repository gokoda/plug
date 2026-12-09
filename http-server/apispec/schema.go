package apispec

import (
	"encoding"
	"encoding/json"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var (
	timeType          = reflect.TypeFor[time.Time]()
	rawMessageType    = reflect.TypeFor[json.RawMessage]()
	textMarshalerType = reflect.TypeFor[encoding.TextMarshaler]()
	jsonMarshalerType = reflect.TypeFor[json.Marshaler]()
	noBodyType        = reflect.TypeFor[NoBody]()
)

// schemas builds JSON Schemas for Go types and collects the named structs
// under components/schemas.
type schemas struct {
	defs  *obj                    // name → schema
	names map[reflect.Type]string // types already named (or being built)
	taken map[string]bool
}

func newSchemas() *schemas {
	return &schemas{defs: newObj(), names: map[reflect.Type]string{}, taken: map[string]bool{}}
}

// of returns the schema for t: a $ref for named structs, inline otherwise.
// It returns a new *obj each time, so callers may add keywords to it.
func (s *schemas) of(t reflect.Type) *obj {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch {
	case t == timeType:
		return newObj().set("type", "string").set("format", "date-time")
	case t == rawMessageType || t.Kind() == reflect.Interface:
		return newObj() // any JSON value
	case implements(t, textMarshalerType):
		o := newObj().set("type", "string")
		if t.Name() == "UUID" {
			o.set("format", "uuid")
		}
		return o
	case implements(t, jsonMarshalerType):
		return newObj() // marshals itself: its shape can't be known
	}
	switch t.Kind() {
	case reflect.Bool:
		return newObj().set("type", "boolean")
	case reflect.Int8, reflect.Int16, reflect.Int32:
		return newObj().set("type", "integer").set("format", "int32")
	case reflect.Int, reflect.Int64:
		return newObj().set("type", "integer").set("format", "int64")
	case reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint, reflect.Uint64, reflect.Uintptr:
		return newObj().set("type", "integer").set("minimum", 0)
	case reflect.Float32:
		return newObj().set("type", "number").set("format", "float")
	case reflect.Float64:
		return newObj().set("type", "number").set("format", "double")
	case reflect.String:
		return newObj().set("type", "string")
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 && t.Kind() == reflect.Slice {
			return newObj().set("type", "string").set("contentEncoding", "base64")
		}
		o := newObj().set("type", "array").set("items", s.of(t.Elem()))
		if t.Kind() == reflect.Array {
			o.set("minItems", t.Len()).set("maxItems", t.Len())
		}
		return o
	case reflect.Map:
		return newObj().set("type", "object").set("additionalProperties", s.of(t.Elem()))
	case reflect.Struct:
		if t.Name() == "" {
			return s.object(t)
		}
		return newObj().set("$ref", "#/components/schemas/"+s.define(t))
	}
	return newObj() // channels, funcs: not JSON
}

func implements(t, iface reflect.Type) bool {
	return t.Implements(iface) || reflect.PointerTo(t).Implements(iface)
}

// define names a struct type and builds its schema once. The name is
// taken before the fields are built, so recursive types refer to it.
func (s *schemas) define(t reflect.Type) string {
	if name, ok := s.names[t]; ok {
		return name
	}
	name := typeName(t, false)
	if s.taken[name] {
		name = typeName(t, true)
		for i := 2; s.taken[name]; i++ {
			name = typeName(t, true) + strconv.Itoa(i)
		}
	}
	s.names[t], s.taken[name] = name, true
	s.defs.set(name, newObj()) // keep its place in the order while building
	s.defs.set(name, s.object(t))
	return name
}

var qualified = regexp.MustCompile(`[\w./-]*\.`)

// typeName makes a component name from a Go type name: generic arguments
// lose their package paths ("Page[…/payrun.PayRun]" → "PagePayRun"), and
// with qualify the package name comes first ("payrun.PayRun").
func typeName(t reflect.Type, qualify bool) string {
	name := qualified.ReplaceAllString(t.Name(), "")
	name = strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' {
			return r
		}
		return -1
	}, name)
	if qualify {
		pkg := t.PkgPath()
		if i := strings.LastIndex(pkg, "/"); i >= 0 {
			pkg = pkg[i+1:]
		}
		name = strings.Map(func(r rune) rune {
			if r == '-' {
				return '_'
			}
			return r
		}, pkg) + "." + name
	}
	return name
}

// field is a struct field as encoding/json sees it.
type field struct {
	name  string
	depth int
	sf    reflect.StructField
	str   bool // ",string"
}

// object builds a struct's object schema.
func (s *schemas) object(t reflect.Type) *obj {
	props, required := newObj(), []any{}
	for _, f := range jsonFields(t) {
		p := s.of(f.sf.Type)
		if f.str {
			p = newObj().set("type", "string")
		}
		if fieldTags(p, f.sf) {
			required = append(required, f.name)
		}
		props.set(f.name, p)
	}
	o := newObj().set("type", "object")
	if props.len() > 0 {
		o.set("properties", props)
	}
	if len(required) > 0 {
		o.set("required", required)
	}
	return o
}

// jsonFields lists t's fields the way encoding/json does: embedded structs
// without a name are flattened, and a shallower field hides a deeper one
// with the same name.
func jsonFields(t reflect.Type) []field {
	var all []field
	var walk func(t reflect.Type, depth int, seen map[reflect.Type]bool)
	walk = func(t reflect.Type, depth int, seen map[reflect.Type]bool) {
		if seen[t] {
			return
		}
		seen[t] = true
		defer delete(seen, t)
		for i := range t.NumField() {
			sf := t.Field(i)
			tag := sf.Tag.Get("json")
			if tag == "-" {
				continue
			}
			name, opts, _ := strings.Cut(tag, ",")
			ft := sf.Type
			for ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if sf.Anonymous && name == "" && ft.Kind() == reflect.Struct {
				walk(ft, depth+1, seen)
				continue
			}
			if !sf.IsExported() {
				continue
			}
			if name == "" {
				name = sf.Name
			}
			all = append(all, field{name: name, depth: depth, sf: sf, str: hasOpt(opts, "string") && isScalar(ft)})
		}
	}
	walk(t, 0, map[reflect.Type]bool{})
	best := map[string]int{}
	for _, f := range all {
		if d, ok := best[f.name]; !ok || f.depth < d {
			best[f.name] = f.depth
		}
	}
	var out []field
	used := map[string]bool{}
	for _, f := range all {
		if f.depth == best[f.name] && !used[f.name] {
			used[f.name] = true
			out = append(out, f)
		}
	}
	return out
}

func hasOpt(opts, want string) bool {
	for o := range strings.SplitSeq(opts, ",") {
		if o == want {
			return true
		}
	}
	return false
}

func isScalar(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Bool, reflect.String, reflect.Float32, reflect.Float64,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return true
	}
	return false
}

// fieldTags adds the doc, description, example, enum and validate tags of
// sf to p and reports whether the field is required.
func fieldTags(p *obj, sf reflect.StructField) (required bool) {
	t := sf.Type
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if d := sf.Tag.Get("doc"); d != "" {
		p.set("description", d)
	} else if d := sf.Tag.Get("description"); d != "" {
		p.set("description", d)
	}
	if ex, ok := sf.Tag.Lookup("example"); ok {
		p.set("examples", []any{typedValue(t, ex)})
	}
	if e := sf.Tag.Get("enum"); e != "" {
		p.set("enum", typedList(t, strings.Split(e, ",")))
	}
	for rule := range strings.SplitSeq(sf.Tag.Get("validate"), ",") {
		key, arg, _ := strings.Cut(strings.TrimSpace(rule), "=")
		switch key {
		case "required":
			required = true
		case "email":
			p.set("format", "email")
		case "url", "uri":
			p.set("format", "uri")
		case "uuid", "uuid4":
			p.set("format", "uuid")
		case "oneof":
			p.set("enum", typedList(t, strings.Fields(arg)))
		case "min", "max", "len", "gt", "gte", "lt", "lte":
			bound(p, t, key, arg)
		}
	}
	return required
}

// bound turns a min/max/len-style rule into the keyword for t's kind:
// lengths for strings, counts for slices and maps, values for numbers.
func bound(p *obj, t reflect.Type, key, arg string) {
	n, err := strconv.ParseFloat(arg, 64)
	if err != nil {
		return
	}
	num := number(n)
	var lo, hi string
	switch t.Kind() {
	case reflect.String:
		lo, hi = "minLength", "maxLength"
	case reflect.Slice, reflect.Array:
		lo, hi = "minItems", "maxItems"
	case reflect.Map:
		lo, hi = "minProperties", "maxProperties"
	default:
		if !isScalar(t) {
			return
		}
		switch key {
		case "gt":
			p.set("exclusiveMinimum", num)
			return
		case "lt":
			p.set("exclusiveMaximum", num)
			return
		}
		lo, hi = "minimum", "maximum"
	}
	switch key {
	case "min", "gte", "gt":
		p.set(lo, num)
	case "max", "lte", "lt":
		p.set(hi, num)
	case "len":
		p.set(lo, num).set(hi, num)
	}
}

func number(n float64) any {
	if n == float64(int64(n)) {
		return int64(n)
	}
	return n
}

// typedValue reads a tag value as t's kind: numbers and booleans as such,
// anything else as a string.
func typedValue(t reflect.Type, s string) any {
	s = strings.TrimSpace(s)
	switch t.Kind() {
	case reflect.Bool:
		if b, err := strconv.ParseBool(s); err == nil {
			return b
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		if n, err := strconv.ParseFloat(s, 64); err == nil && !implements(t, textMarshalerType) {
			return number(n)
		}
	}
	return s
}

func typedList(t reflect.Type, items []string) []any {
	out := make([]any, 0, len(items))
	for _, it := range items {
		if it = strings.TrimSpace(it); it != "" {
			out = append(out, typedValue(t, it))
		}
	}
	return out
}
