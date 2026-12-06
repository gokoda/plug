package httpclient

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestTracePropagationAndRetriesInOneSpan(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})

	var calls atomic.Int32
	var seen string
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r.Header.Get("traceparent")
		if calls.Add(1) == 1 {
			w.WriteHeader(503)
			return
		}
		_, _ = w.Write([]byte(`{}`))
	})
	c := New(Config{BaseURL: "http://ledger"}, quiet, fast, WithTransport(HandlerTransport(h)))
	ctx, parent := tp.Tracer("t").Start(context.Background(), "handler")
	if _, err := Get[map[string]any](ctx, c, "/balances/1"); err != nil {
		t.Fatal(err)
	}
	parent.End()

	var client sdktrace.ReadOnlySpan
	for _, s := range spans.Ended() {
		if s.SpanKind() == trace.SpanKindClient {
			client = s
		}
	}
	if client == nil || client.Parent().SpanID() != parent.SpanContext().SpanID() {
		t.Fatalf("client span missing or not a child of the caller's span")
	}
	if seen == "" || seen[36:52] != client.SpanContext().SpanID().String() {
		t.Errorf("traceparent %q should carry the client span", seen)
	}
	for _, a := range client.Attributes() {
		if a.Key == "http.request.resend_count" && a.Value.AsInt64() != 1 {
			t.Errorf("resend_count = %d", a.Value.AsInt64())
		}
	}

	failing := New(Config{BaseURL: "http://127.0.0.1:1", Retries: -1}, quiet)
	_, _ = Get[map[string]any](context.Background(), failing, "/x")
	last := spans.Ended()[len(spans.Ended())-1]
	if last.Status().Code != codes.Error {
		t.Error("a network failure should mark the span as an error")
	}
}
