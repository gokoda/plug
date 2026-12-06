package httpclient

import (
	"context"
	"net/http"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const instrumentation = "github.com/gokoda/plug/http-client"

var duration, _ = otel.Meter(instrumentation).Float64Histogram("http.client.request.duration",
	metric.WithUnit("s"), metric.WithDescription("Duration of HTTP client requests, retries included."))

// startSpan starts a client span for req and writes its traceparent into
// the request headers.
func startSpan(ctx context.Context, req *http.Request) (context.Context, trace.Span) {
	ctx, span := otel.Tracer(instrumentation).Start(ctx, req.Method, trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("http.request.method", req.Method),
			attribute.String("url.full", req.URL.Redacted()),
			attribute.String("server.address", req.URL.Hostname()),
		))
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))
	return ctx, span
}

// endSpan records the outcome on the span and the duration histogram.
func endSpan(ctx context.Context, span trace.Span, req *http.Request, resp *http.Response, err error, tries int, start time.Time) {
	attrs := []attribute.KeyValue{
		attribute.String("http.request.method", req.Method),
		attribute.String("server.address", req.URL.Hostname()),
	}
	span.SetAttributes(attribute.Int("http.request.resend_count", max(tries-1, 0)))
	switch {
	case resp != nil:
		attrs = append(attrs, attribute.Int("http.response.status_code", resp.StatusCode))
		span.SetAttributes(attribute.Int("http.response.status_code", resp.StatusCode))
		if resp.StatusCode >= 500 {
			span.SetStatus(codes.Error, http.StatusText(resp.StatusCode))
		}
	case err != nil:
		attrs = append(attrs, attribute.String("error.type", "network"))
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attrs...))
}
