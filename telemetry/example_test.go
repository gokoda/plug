package telemetry_test

import (
	"context"
	"log/slog"
	"os"

	"github.com/gokoda/core/app"
	"github.com/gokoda/plug/telemetry"
)

func Example() {
	ctx := context.Background()
	tel, err := telemetry.Setup(ctx, "payrun", telemetry.Config{
		// Endpoint: "otel-collector:4317", Insecure: true,
	})
	if err != nil {
		panic(err)
	}
	logger := slog.New(telemetry.LogHandler(slog.NewJSONHandler(os.Stdout, nil)))
	a := app.New("payrun", app.WithLogger(logger))
	a.Add(tel) // first, so it flushes last
	// Output:
}
