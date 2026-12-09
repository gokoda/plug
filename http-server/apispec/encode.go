package apispec

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
)

// obj is a JSON object that keeps its keys in insertion order, so the
// document reads top-down (openapi, info, paths…) in JSON and YAML alike.
type obj struct {
	keys []string
	vals map[string]any
}

func newObj() *obj { return &obj{vals: map[string]any{}} }

// set adds or replaces k and returns o, for chaining.
func (o *obj) set(k string, v any) *obj {
	if _, ok := o.vals[k]; !ok {
		o.keys = append(o.keys, k)
	}
	o.vals[k] = v
	return o
}

func (o *obj) get(k string) (any, bool) {
	v, ok := o.vals[k]
	return v, ok
}

func (o *obj) len() int { return len(o.keys) }

// MarshalJSON writes the keys in order.
func (o *obj) MarshalJSON() ([]byte, error) {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, k := range o.keys {
		if i > 0 {
			b.WriteByte(',')
		}
		kb, _ := marshalJSON(k)
		b.Write(kb)
		b.WriteByte(':')
		vb, err := marshalJSON(o.vals[k])
		if err != nil {
			return nil, err
		}
		b.Write(vb)
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

// marshalJSON encodes v without escaping <, > and &, which descriptions use.
func marshalJSON(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(b.Bytes(), "\n"), nil
}

// toYAML writes a document made of *obj, []any and scalars as block-style
// YAML. Strings are written plain only when that can't be misread, and in
// JSON-style double quotes otherwise, which YAML reads the same way.
func toYAML(v any) []byte {
	var b bytes.Buffer
	switch v := v.(type) {
	case *obj:
		if v.len() == 0 {
			b.WriteString("{}\n")
		} else {
			yamlMap(&b, v, 0, false)
		}
	case []any:
		if len(v) == 0 {
			b.WriteString("[]\n")
		} else {
			yamlSeq(&b, v, 0)
		}
	default:
		b.WriteString(yamlScalar(v) + "\n")
	}
	return b.Bytes()
}

func pad(b *bytes.Buffer, n int) { b.WriteString(strings.Repeat(" ", n)) }

// yamlMap writes o's entries at indent; with inline set, the first entry
// continues the current line (after a sequence's "- ").
func yamlMap(b *bytes.Buffer, o *obj, indent int, inline bool) {
	for i, k := range o.keys {
		if i > 0 || !inline {
			pad(b, indent)
		}
		b.WriteString(yamlString(k))
		b.WriteByte(':')
		yamlValue(b, o.vals[k], indent)
	}
}

func yamlSeq(b *bytes.Buffer, items []any, indent int) {
	for _, it := range items {
		pad(b, indent)
		b.WriteByte('-')
		switch it := it.(type) {
		case *obj:
			if it.len() == 0 {
				b.WriteString(" {}\n")
				continue
			}
			b.WriteByte(' ')
			yamlMap(b, it, indent+2, true)
		case []any:
			if len(it) == 0 {
				b.WriteString(" []\n")
				continue
			}
			b.WriteByte('\n')
			yamlSeq(b, it, indent+2)
		default:
			b.WriteString(" " + yamlScalar(it) + "\n")
		}
	}
}

// yamlValue writes the value of a mapping entry whose key is at indent.
func yamlValue(b *bytes.Buffer, v any, indent int) {
	switch v := v.(type) {
	case *obj:
		if v.len() == 0 {
			b.WriteString(" {}\n")
			return
		}
		b.WriteByte('\n')
		yamlMap(b, v, indent+2, false)
	case []any:
		if len(v) == 0 {
			b.WriteString(" []\n")
			return
		}
		b.WriteByte('\n')
		yamlSeq(b, v, indent+2)
	default:
		b.WriteString(" " + yamlScalar(v) + "\n")
	}
}

func yamlScalar(v any) string {
	switch v := v.(type) {
	case nil:
		return "null"
	case string:
		return yamlString(v)
	case bool:
		return strconv.FormatBool(v)
	case int:
		return strconv.Itoa(v)
	case int64:
		return strconv.FormatInt(v, 10)
	case uint64:
		return strconv.FormatUint(v, 10)
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64)
	}
	b, _ := marshalJSON(v)
	return string(b)
}

// yamlString writes s plain when it is clearly a plain string: it starts
// with a letter, '_' or '/', holds only safe characters, and isn't a word
// YAML reads as a boolean or null. Anything else is double-quoted.
func yamlString(s string) string {
	if plainSafe(s) {
		return s
	}
	b, _ := marshalJSON(s)
	return string(b)
}

func plainSafe(s string) bool {
	if s == "" || s[len(s)-1] == ' ' {
		return false
	}
	switch strings.ToLower(s) {
	case "true", "false", "yes", "no", "on", "off", "y", "n", "null", "~":
		return false
	}
	for i, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r == '_', r == '/':
		case i == 0:
			return false
		case r >= '0' && r <= '9', r == ' ', r == '.', r == '-', r == '(', r == ')', r == '{', r == '}', r == '+':
		default:
			return false
		}
	}
	return true
}
