package nats

import (
	"testing"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/gokoda/core/errs"
)

type payslip struct {
	Employee string `json:"employee"`
	Net      int64  `json:"net"`
}

func TestCodecs(t *testing.T) {
	j := JSON[payslip]()
	b, err := j.Encode(payslip{"emp_1", 500})
	if err != nil || string(b) != `{"employee":"emp_1","net":500}` {
		t.Fatalf("JSON encode = %s, %v", b, err)
	}
	if v, err := j.Decode(b); err != nil || v.Net != 500 {
		t.Errorf("JSON decode = %+v, %v", v, err)
	}
	if _, err := j.Decode([]byte("{oops")); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("bad JSON should be invalid: %v", err)
	}
	p := Proto[*wrapperspb.StringValue]()
	pb, err := p.Encode(wrapperspb.String("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if v, err := p.Decode(pb); err != nil || v.GetValue() != "hello" {
		t.Errorf("Proto decode = %v, %v", v, err)
	}
	if _, err := p.Decode([]byte{0xff, 0xff, 0xff}); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("bad proto should be invalid: %v", err)
	}
	if b, _ := Raw().Encode([]byte("x")); string(b) != "x" {
		t.Error("Raw")
	}
	if s, _ := String().Decode([]byte("y")); s != "y" {
		t.Error("String")
	}
}
