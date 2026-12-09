# Gokoda plug

**Gokoda** = **Go** + **okada**, the motorbike taxi that gets you anywhere in Salone (Sierra Leone): quick, light, and through any traffic.

`github.com/gokoda/plug` holds the infrastructure adapters of the Gokoda toolkit. Each adapter is its own Go module, so a service only pulls in the drivers it imports.

| Module | Package | What it gives you |
| --- | --- | --- |
| `github.com/gokoda/plug/pg` | `pg` | Postgres pool, transactions in the context, migrations, advisory locks, errors mapped to `errs` kinds |
| `github.com/gokoda/plug/es` | `es` | Elasticsearch client, typed indexes with keyset paging, query builders and a bulk indexer |
| `github.com/gokoda/plug/redis` | `redis` | Redis client behind a `Store` interface, typed cache with `GetOrLoad`, idempotency keys, and the `memredis` fake |
| `github.com/gokoda/plug/telemetry` | `telemetry` | OpenTelemetry setup: OTLP export of traces and metrics, W3C propagation, trace IDs in logs |
| `github.com/gokoda/plug/http-server` | `httpserver` | HTTP API on `net/http`: error-returning handlers, JSON errors, request IDs, access log, `/healthz` and `/readyz` |
| `github.com/gokoda/plug/pulsar` | `pulsar` | Typed producers and consumers, codecs, dead-lettering, a `core/event.Publisher`, and the `membus` in-memory fake |
| `github.com/gokoda/plug/nats` | `nats` | NATS JetStream with the same API as `pulsar`: typed producers and consumers, dead-lettering, per-key ordering across replicas, broadcast consumers for cache invalidation, deduplication, a `core/event.Publisher`, and the `membus` fake; about 50 MB of memory instead of Pulsar's 1 GB or more |
| `github.com/gokoda/plug/etcd` | `etcd` | Optional service discovery on etcd: servers register themselves under the service's name, clients call `discovery:///payroll` instead of an IP and port; only needed where DNS names don't reach |
| `github.com/gokoda/plug/events` | `events` | Which topic each domain event goes to and how it is encoded (JSON or a protobuf envelope); the catalog porm, the pulsar publisher and consumers follow |
| `github.com/gokoda/plug/grpc-server` | `grpcserver` | gRPC services with request IDs, logging, recovery, errs → status codes with ErrorInfo, an auth hook and the health service |
| `github.com/gokoda/plug/grpc-client` | `grpcclient` | gRPC connections with request ID/caller propagation, default deadlines, retries of `UNAVAILABLE` and status → `errs` mapping |
| `github.com/gokoda/plug/http-client` | `httpclient` | Typed JSON calls, retries for safe requests, request ID propagation, error responses back to `errs` kinds |

Every adapter is instrumented with the OpenTelemetry API (spans and metrics are no-ops until `telemetry.Setup` installs providers), loads its `Config` with `github.com/gokoda/core/config`, plugs into `app.App` as a component, and maps driver errors to `github.com/gokoda/core/errs` kinds.

## License

MIT
