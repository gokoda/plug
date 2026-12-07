package telemetry

import (
	"context"

	"github.com/gokoda/core/gokoda"
)

// Module sets up OpenTelemetry for a gokoda service from OTEL_ENDPOINT,
// OTEL_INSECURE, OTEL_SAMPLE_RATIO, OTEL_ENVIRONMENT and the other Config
// fields with the OTEL_ prefix, and adds trace and span IDs to the
// service's logs. OTEL_ENVIRONMENT defaults to the service's ENVIRONMENT. With no endpoint nothing is exported, but trace context
// still flows between services.
//
// Add it first, so the providers are in place before other modules build
// their clients.
func Module() gokoda.Module {
	return gokoda.NewModule("telemetry", func(b *gokoda.Binder) error {
		var cfg Config
		if err := b.Config("OTEL", &cfg); err != nil {
			return err
		}
		if cfg.Environment == "" {
			cfg.Environment = b.Environment()
		}
		t, err := Setup(context.Background(), b.Service(), cfg)
		if err != nil {
			return err
		}
		b.WrapLogs(LogHandler)
		b.Provide(func() *Telemetry { return t })
		return nil
	})
}
