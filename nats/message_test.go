package nats

import (
	"context"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"

	"github.com/gokoda/core/meta"
)

func TestHeaderRoundTrip(t *testing.T) {
	at := time.Date(2026, 12, 8, 9, 30, 0, 123456789, time.UTC)
	h := toHeader(map[string]string{PropRequestID: "req_1", "traceparent": "00-abc-def-01"}, "emp_1", at)
	h.Set("Nats-Msg-Id", "evt_1") // set by JetStream publishing, not a property
	props, key, got := fromHeader(h)
	if key != "emp_1" || !got.Equal(at) || props[PropRequestID] != "req_1" || props["traceparent"] != "00-abc-def-01" {
		t.Errorf("props %v, key %q, time %v", props, key, got)
	}
	if _, ok := props["Nats-Msg-Id"]; ok || len(props) != 2 {
		t.Errorf("NATS's own headers leaked into the properties: %v", props)
	}
	if _, key, _ := fromHeader(natsgo.Header{}); key != "" {
		t.Error("no key header should give no key")
	}
}

func TestOutPropertiesAddsTheRequestID(t *testing.T) {
	ctx := meta.WithRequestID(context.Background(), "req_9")
	in := map[string]string{"a": "b"}
	out := outProperties(ctx, in)
	if out[PropRequestID] != "req_9" || out["a"] != "b" || len(in) != 1 {
		t.Errorf("out = %v, in = %v", out, in)
	}
	if outProperties(ctx, map[string]string{PropRequestID: "req_1"})[PropRequestID] != "req_1" {
		t.Error("an explicit request ID was overwritten")
	}
}
