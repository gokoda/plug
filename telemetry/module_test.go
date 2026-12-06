package telemetry_test

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"

	"github.com/gokoda/core/gokoda"
	"github.com/gokoda/plug/telemetry"
)

type uses struct{ Telemetry *telemetry.Telemetry }

func TestModuleInstallsProviders(t *testing.T) {
	t.Setenv("OTEL_ENDPOINT", "127.0.0.1:1") // exporters connect lazily
	t.Setenv("OTEL_INSECURE", "true")
	u := &uses{}
	_, err := gokoda.New("payroll").Modules(telemetry.Module()).Bind(func(b *gokoda.Binder) { b.Use(u) }).Build(context.Background())
	if err != nil || u.Telemetry == nil {
		t.Fatalf("Build = %v, %v", u.Telemetry, err)
	}
	_, span := otel.Tracer("t").Start(context.Background(), "x")
	if !span.SpanContext().IsValid() {
		t.Error("the module must install a recording tracer provider")
	}
	span.End()
	stopCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_ = u.Telemetry.Stop(stopCtx) // nothing listens at the endpoint
	t.Setenv("OTEL_SAMPLE_RATIO", "lots")
	if _, err := gokoda.New("x").Modules(telemetry.Module()).Build(context.Background()); err == nil {
		t.Error("bad settings must fail the service")
	}
}
