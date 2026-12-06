package grpcclient

import (
	"context"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/gokoda/core/meta"
)

func TestClientSpansAndPropagation(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	_, addr := startServer(t)
	c := dial(t, Config{Target: addr})

	ctx, parent := tp.Tracer("t").Start(meta.WithRequestID(context.Background(), "req_t"), "handler")
	_, _ = say(ctx, c, "echo")
	_, _ = say(ctx, c, "notfound")
	cs, _ := c.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, "/test.Echo/Count")
	_ = cs.SendMsg(wrapperspb.String("ok"))
	_ = cs.CloseSend()
	for cs.RecvMsg(new(wrapperspb.StringValue)) == nil {
	}
	parent.End()

	var client []sdktrace.ReadOnlySpan
	for _, s := range spans.Ended() {
		if s.SpanKind() == trace.SpanKindClient {
			client = append(client, s)
		}
	}
	if len(client) != 3 {
		t.Fatalf("client spans = %d (the stream's span must end at EOF)", len(client))
	}
	for _, s := range client {
		if s.Parent().SpanID() != parent.SpanContext().SpanID() {
			t.Errorf("%s is not a child of the caller", s.Name())
		}
	}
	if client[0].Name() != "test.Echo/Say" || client[1].Status().Code != otelcodes.Error || client[2].Name() != "test.Echo/Count" {
		t.Errorf("spans = %s %v %s", client[0].Name(), client[1].Status(), client[2].Name())
	}
	if !strings.HasSuffix(client[0].Name(), "Say") {
		t.Error("name")
	}
}
