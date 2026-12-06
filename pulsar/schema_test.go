package pulsar

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"
)

type address struct {
	City string `json:"city"`
}

type audit struct {
	By string `json:"by"`
}

type payslipEvent struct {
	audit
	Employee string            `json:"employee"`
	Net      int64             `json:"net"`
	Rate     float64           `json:"rate"`
	Paid     bool              `json:"paid"`
	At       time.Time         `json:"at"`
	Note     *string           `json:"note"`
	Tags     []string          `json:"tags,omitempty"`
	Meta     map[string]string `json:"meta"`
	Home     address           `json:"home"`
	Blob     []byte            `json:"blob"`
	Skip     string            `json:"-"`
	hidden   int
}

func TestAvroSchema(t *testing.T) {
	def, err := avroSchema(reflectTypeOf[payslipEvent]())
	if err != nil {
		t.Fatal(err)
	}
	var s map[string]any
	if err := json.Unmarshal([]byte(def), &s); err != nil {
		t.Fatalf("not JSON: %s", def)
	}
	if s["type"] != "record" || s["name"] != "payslipEvent" || s["namespace"] != "github.com.gokoda.plug.pulsar" {
		t.Errorf("record = %v", s)
	}
	got := map[string]string{}
	for _, f := range s["fields"].([]any) {
		m := f.(map[string]any)
		b, _ := json.Marshal(m["type"])
		got[m["name"].(string)] = string(b)
	}
	want := map[string]string{
		"by":       `"string"`, // embedded struct flattened
		"employee": `"string"`,
		"net":      `"long"`,
		"rate":     `"double"`,
		"paid":     `"boolean"`,
		"at":       `"string"`,
		"note":     `["null","string"]`,
		"tags":     `["null",{"items":"string","type":"array"}]`,
		"meta":     `["null",{"type":"map","values":"string"}]`,
		"blob":     `"string"`,
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("field %s = %s, want %s", k, got[k], v)
		}
	}
	if !strings.Contains(got["home"], `"name":"address"`) {
		t.Errorf("nested record = %s", got["home"])
	}
	if _, ok := got["Skip"]; ok || len(got) != 11 {
		t.Errorf("fields = %v", got)
	}
}

type node struct {
	Next *node `json:"next"`
}

func TestAvroSchemaEdgeCases(t *testing.T) {
	if def, err := avroSchema(reflectTypeOf[node]()); err != nil || !strings.Contains(def, `["null","node"]`) {
		t.Errorf("recursive type = %s, %v", def, err)
	}
	if _, err := avroSchema(reflectTypeOf[struct{ C chan int }]()); err == nil {
		t.Error("channels have no schema")
	}
	if _, err := avroSchema(reflectTypeOf[struct{ M map[int]string }]()); err == nil {
		t.Error("non-string map keys have no Avro schema")
	}
	defer func() {
		if recover() == nil {
			t.Error("JSONSchema of an undescribable type should panic")
		}
	}()
	JSONSchema[struct{ F func() }]()
}

func TestSchemaCodecs(t *testing.T) {
	js := JSONSchema[payslipEvent]()
	if js.Schema() == nil || schemaOf(js) == nil || schemaOf(JSON[int]()) != nil {
		t.Error("schemaOf")
	}
	b, _ := js.Encode(payslipEvent{Employee: "emp_1"})
	if v, err := js.Decode(b); err != nil || v.Employee != "emp_1" {
		t.Error("JSONSchema must encode like JSON")
	}
	ps := ProtoSchema[*wrapperspb.StringValue]()
	b, _ = ps.Encode(wrapperspb.String("x"))
	if v, err := ps.Decode(b); err != nil || v.GetValue() != "x" || ps.Schema() == nil {
		t.Error("ProtoSchema")
	}
}

func reflectTypeOf[T any]() reflect.Type { return reflect.TypeFor[T]() }
