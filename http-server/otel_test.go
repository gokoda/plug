package httpserver

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestTracingAndMetrics(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	otel.SetTextMapPropagator(propagation.TraceContext{})

	s := New(Config{})
	var handlerSpan trace.SpanContext
	s.HandleFunc("GET /payruns/{id}", func(w http.ResponseWriter, r *http.Request) error {
		handlerSpan = trace.SpanContextFromContext(r.Context())
		return JSON(w, 200, "ok")
	})
	s.HandleFunc("GET /boom", func(w http.ResponseWriter, r *http.Request) error { panic("x") })
	h := s.Handler()

	parent := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	req := httptest.NewRequest("GET", "/payruns/run_1", nil)
	req.Header.Set("traceparent", parent)
	h.ServeHTTP(httptest.NewRecorder(), req)
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/boom", nil))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/nope/run_7", nil))

	ended := spans.Ended()
	if len(ended) != 3 {
		t.Fatalf("spans = %d", len(ended))
	}
	ok, boom := ended[0], ended[1]
	if ended[2].Name() != "POST unmatched" {
		t.Errorf("unmatched span = %q", ended[2].Name())
	}
	if ok.Name() != "GET /payruns/{id}" || ok.SpanKind() != trace.SpanKindServer || ok.Parent().TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Errorf("span = %s kind %v parent %v", ok.Name(), ok.SpanKind(), ok.Parent())
	}
	if handlerSpan.SpanID() != ok.SpanContext().SpanID() {
		t.Error("the handler's context should carry the server span")
	}
	if boom.Status().Code != codes.Error {
		t.Error("5xx should mark the span as an error")
	}
	attrs := map[attribute.Key]attribute.Value{}
	for _, a := range ok.Attributes() {
		attrs[a.Key] = a.Value
	}
	if attrs["http.route"].AsString() != "GET /payruns/{id}" || attrs["http.response.status_code"].AsInt64() != 200 {
		t.Errorf("attributes = %v", attrs)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "http.server.request.duration" {
				found = len(m.Data.(metricdata.Histogram[float64]).DataPoints) == 3
			}
		}
	}
	if !found {
		t.Error("duration histogram missing")
	}
}
