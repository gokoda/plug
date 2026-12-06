package grpcclient

import (
	"context"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const instrumentation = "github.com/gokoda/plug/grpc-client"

var duration, _ = otel.Meter(instrumentation).Float64Histogram("rpc.client.call.duration",
	metric.WithUnit("s"), metric.WithDescription("Duration of gRPC client calls, retries included."))

// mdCarrier adapts gRPC metadata to the OpenTelemetry propagator.
type mdCarrier metadata.MD

func (c mdCarrier) Get(k string) string {
	if v := metadata.MD(c).Get(k); len(v) > 0 {
		return v[0]
	}
	return ""
}
func (c mdCarrier) Set(k, v string) { metadata.MD(c).Set(k, v) }
func (c mdCarrier) Keys() []string {
	out := make([]string, 0, len(c))
	for k := range c {
		out = append(out, k)
	}
	return out
}

func startSpan(ctx context.Context, method string) (context.Context, trace.Span) {
	service, name := splitMethod(method)
	return otel.Tracer(instrumentation).Start(ctx, strings.TrimPrefix(method, "/"), trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("rpc.system", "grpc"),
			attribute.String("rpc.service", service),
			attribute.String("rpc.method", name),
		))
}

func endSpan(ctx context.Context, span trace.Span, method string, err error, start time.Time) {
	code := status.Code(err)
	span.SetAttributes(attribute.Int("rpc.grpc.status_code", int(code)))
	if code != codes.OK {
		span.SetStatus(otelcodes.Error, status.Convert(err).Message())
	}
	span.End()
	service, name := splitMethod(method)
	duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(
		attribute.String("rpc.system", "grpc"),
		attribute.String("rpc.service", service),
		attribute.String("rpc.method", name),
		attribute.Int("rpc.grpc.status_code", int(code)),
	))
}

func splitMethod(full string) (string, string) {
	full = strings.TrimPrefix(full, "/")
	if i := strings.LastIndex(full, "/"); i >= 0 {
		return full[:i], full[i+1:]
	}
	return full, ""
}
