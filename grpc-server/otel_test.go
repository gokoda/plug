package grpcserver

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"
)

func TestServerSpans(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	e := start(t, Config{})

	ctx := metadata.AppendToOutgoingContext(context.Background(), "traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	if _, err := e.say(ctx, "hi"); err != nil {
		t.Fatal(err)
	}
	_, _ = e.say(context.Background(), "plain")
	_, _ = e.say(context.Background(), "notfound")

	byStatus := map[otelcodes.Code]int{}
	var ok sdktrace.ReadOnlySpan
	for _, s := range spans.Ended() {
		if s.SpanKind() != trace.SpanKindServer || s.Name() != "test.Echo/Say" {
			continue
		}
		byStatus[s.Status().Code]++
		if ok == nil {
			ok = s
		}
	}
	if ok == nil || ok.Parent().TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("first span should continue the caller's trace: %v", ok)
	}
	if byStatus[otelcodes.Error] != 1 {
		t.Errorf("only the internal error should mark a span as failed (not found is the caller's problem): %v", byStatus)
	}
	if s, m := splitMethod("/pkg.Svc/Do"); s != "pkg.Svc" || m != "Do" {
		t.Errorf("splitMethod = %s %s", s, m)
	}
}
