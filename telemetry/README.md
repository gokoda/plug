# Gokoda telemetry

**Gokoda** = **Go** + **okada**, the motorbike taxi that gets you anywhere in Salone (Sierra Leone): quick, light, and through any traffic.

`github.com/gokoda/plug/telemetry` sets up OpenTelemetry for a service: traces and metrics exported over OTLP/gRPC, W3C trace-context propagation, and trace IDs on log lines.

```sh
go get github.com/gokoda/plug/telemetry
```

## Quick start

```go
tel, err := telemetry.Setup(ctx, "payrun", cfg.Telemetry) // PAYRUN_OTEL_ENDPOINT=otel-collector:4317, …
logger := slog.New(telemetry.LogHandler(log.New(cfg.Log).Handler()))
a := app.New("payrun", app.WithLogger(logger))
a.Add(tel)                                                 // add first: it flushes last
```

## What gets traced

The Gokoda adapters depend only on the OpenTelemetry API, so they report as soon as `Setup` installs providers:

| Module | Spans | Metrics |
| --- | --- | --- |
| `http-server` / `http-client` | one per request / call, `traceparent` propagated | `http.server.request.duration`, `http.client.request.duration` |
| `grpc-server` / `grpc-client` | one per call, propagated in metadata | `rpc.server.call.duration`, `rpc.client.call.duration` |
| `pg` | one per query (bound statements only, never values) | |
| `pulsar` | producer and consumer spans, context in message properties | |
| `porm` | the outbox carries the trace from the request to the consumers | |

## Configuration

`ENDPOINT` (empty: propagate only, export nothing), `INSECURE`, `SAMPLE_RATIO` (1; callers' sampling decisions are followed), `METRIC_INTERVAL` (30s), `SERVICE_VERSION`, `ENVIRONMENT` (reported as `deployment.environment.name`; with `telemetry.Module` it defaults to the service's own `ENVIRONMENT`, so setting `ENVIRONMENT=prod` once labels the logs, banner and telemetry).

## License

MIT
