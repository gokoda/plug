// Package telemetry sets up OpenTelemetry for a service: traces and metrics
// exported over OTLP/gRPC to a collector, W3C trace-context propagation, and
// trace IDs on log lines.
//
//	tel, err := telemetry.Setup(ctx, "payrun", cfg.Telemetry) // PAYRUN_OTEL_ENDPOINT, …
//	a.Add(tel)                                                 // first, so it flushes last
//
// The other gokoda adapters (HTTP, gRPC, Postgres, Pulsar, porm) depend only
// on the OpenTelemetry API: their spans and metrics are no-ops until Setup
// installs providers, so services that don't call Setup pay nothing.
//
// With no endpoint configured, Setup still installs propagation, so trace
// context flows between services, but exports nothing.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
)

// Config holds the exporter settings. Load it with github.com/gokoda/core/config.
type Config struct {
	// Endpoint is the collector's OTLP/gRPC address, such as
	// "otel-collector:4317". Empty disables export.
	Endpoint string `env:"ENDPOINT"`
	// Insecure sends without TLS, as in-cluster collectors usually expect.
	Insecure bool `env:"INSECURE"`
	// SampleRatio is the fraction of new traces to record (default 1). A
	// trace started by a caller follows the caller's decision.
	SampleRatio float64 `env:"SAMPLE_RATIO" default:"1"`
	// MetricInterval is how often metrics are exported (default 30s).
	MetricInterval time.Duration `env:"METRIC_INTERVAL" default:"30s"`
	// Version is reported as service.version.
	Version string `env:"SERVICE_VERSION"`
	// Environment is reported as deployment.environment.name, such as
	// "prod"; with Module it defaults to the service's ENVIRONMENT.
	Environment string `env:"ENVIRONMENT"`
}

// Telemetry is the installed providers. It is an app.Component: Stop
// flushes what is buffered and shuts the exporters down.
type Telemetry struct {
	tp *sdktrace.TracerProvider
	mp *sdkmetric.MeterProvider
}

// Setup installs the global tracer and meter providers and the W3C
// trace-context and baggage propagators. Exporters connect lazily, so Setup
// doesn't fail when the collector is down.
func Setup(ctx context.Context, service string, cfg Config) (*Telemetry, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	if cfg.Endpoint == "" {
		return &Telemetry{}, nil
	}
	if cfg.SampleRatio <= 0 || cfg.SampleRatio > 1 {
		cfg.SampleRatio = 1
	}
	if cfg.MetricInterval <= 0 {
		cfg.MetricInterval = 30 * time.Second
	}
	attrs := []resource.Option{resource.WithAttributes(semconv.ServiceName(service))}
	if cfg.Version != "" {
		attrs = append(attrs, resource.WithAttributes(semconv.ServiceVersion(cfg.Version)))
	}
	if cfg.Environment != "" {
		attrs = append(attrs, resource.WithAttributes(semconv.DeploymentEnvironmentNameKey.String(cfg.Environment)))
	}
	res, err := resource.New(ctx, append(attrs, resource.WithHost(), resource.WithProcessRuntimeName())...)
	if err != nil {
		return nil, fmt.Errorf("telemetry: resource: %w", err)
	}

	topts := []otlptracegrpc.Option{otlptracegrpc.WithEndpoint(cfg.Endpoint)}
	mopts := []otlpmetricgrpc.Option{otlpmetricgrpc.WithEndpoint(cfg.Endpoint)}
	if cfg.Insecure {
		topts = append(topts, otlptracegrpc.WithInsecure())
		mopts = append(mopts, otlpmetricgrpc.WithInsecure())
	}
	texp, err := otlptracegrpc.New(ctx, topts...)
	if err != nil {
		return nil, fmt.Errorf("telemetry: trace exporter: %w", err)
	}
	mexp, err := otlpmetricgrpc.New(ctx, mopts...)
	if err != nil {
		return nil, fmt.Errorf("telemetry: metric exporter: %w", err)
	}
	t := &Telemetry{
		tp: sdktrace.NewTracerProvider(
			sdktrace.WithResource(res),
			sdktrace.WithBatcher(texp),
			sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))),
		),
		mp: sdkmetric.NewMeterProvider(
			sdkmetric.WithResource(res),
			sdkmetric.WithReader(sdkmetric.NewPeriodicReader(mexp, sdkmetric.WithInterval(cfg.MetricInterval))),
		),
	}
	otel.SetTracerProvider(t.tp)
	otel.SetMeterProvider(t.mp)
	return t, nil
}

// Name returns the component name.
func (t *Telemetry) Name() string { return "telemetry" }

// Start does nothing; Setup already installed the providers.
func (t *Telemetry) Start(context.Context) error { return nil }

// Stop flushes buffered spans and metrics and shuts the exporters down,
// within ctx's deadline.
func (t *Telemetry) Stop(ctx context.Context) error {
	var errs []error
	if t.tp != nil {
		errs = append(errs, t.tp.Shutdown(ctx))
	}
	if t.mp != nil {
		errs = append(errs, t.mp.Shutdown(ctx))
	}
	return errors.Join(errs...)
}

// LogHandler wraps h so log records written with a context that carries a
// span get "trace_id" and "span_id", linking logs to traces:
//
//	logger := log.New(cfg.Log) // or any *slog.Logger
//	logger = slog.New(telemetry.LogHandler(logger.Handler()))
func LogHandler(h slog.Handler) slog.Handler { return traceHandler{h} }

type traceHandler struct{ slog.Handler }

func (h traceHandler) Handle(ctx context.Context, r slog.Record) error {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		r = r.Clone()
		r.AddAttrs(slog.String("trace_id", sc.TraceID().String()), slog.String("span_id", sc.SpanID().String()))
	}
	return h.Handler.Handle(ctx, r)
}

func (h traceHandler) WithAttrs(a []slog.Attr) slog.Handler {
	return traceHandler{h.Handler.WithAttrs(a)}
}
func (h traceHandler) WithGroup(n string) slog.Handler { return traceHandler{h.Handler.WithGroup(n)} }
