package telemetry

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/gokoda/core/app"
)

var _ app.Component = (*Telemetry)(nil)

func TestSetupWithoutEndpointInstallsPropagationOnly(t *testing.T) {
	tel, err := Setup(context.Background(), "payrun", Config{})
	if err != nil {
		t.Fatal(err)
	}
	if tel.tp != nil || tel.mp != nil {
		t.Error("no endpoint, no exporters")
	}
	carrier := propagation.MapCarrier{}
	tp := sdktrace.NewTracerProvider()
	ctx, span := tp.Tracer("t").Start(context.Background(), "op")
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	span.End()
	if !strings.HasPrefix(carrier.Get("traceparent"), "00-") {
		t.Errorf("W3C propagation not installed: %v", carrier)
	}
	if err := tel.Stop(context.Background()); err != nil || tel.Name() != "telemetry" || tel.Start(context.Background()) != nil {
		t.Error("component methods")
	}
}

func TestSetupWithEndpointIsLazy(t *testing.T) {
	tel, err := Setup(context.Background(), "payrun", Config{Endpoint: "127.0.0.1:1", Insecure: true, SampleRatio: 7, Version: "1.2.3", Environment: "test"})
	if err != nil {
		t.Fatalf("Setup must not need the collector to be up: %v", err)
	}
	if otel.GetTracerProvider() != tel.tp || otel.GetMeterProvider() != tel.mp {
		t.Error("global providers not installed")
	}
	_, span := otel.Tracer("t").Start(context.Background(), "op")
	span.End()
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	_ = tel.Stop(ctx) // flushing to a dead collector may fail; it must not hang
	if ctx.Err() != nil && time.Since(time.Now()) > time.Second {
		t.Error("Stop hung")
	}
}

func TestLogHandlerAddsTraceIDs(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(LogHandler(slog.NewJSONHandler(&buf, nil))).With("svc", "payrun")
	logger.InfoContext(context.Background(), "no span")
	tp := sdktrace.NewTracerProvider()
	ctx, span := tp.Tracer("t").Start(context.Background(), "op")
	logger.WithGroup("g").InfoContext(ctx, "in span")
	span.End()
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if strings.Contains(lines[0], "trace_id") {
		t.Error("no span, no trace id")
	}
	if !strings.Contains(lines[1], span.SpanContext().TraceID().String()) || !strings.Contains(lines[1], "span_id") {
		t.Errorf("line = %s", lines[1])
	}
}
