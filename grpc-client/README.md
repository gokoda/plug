# Gokoda grpc-client

**Gokoda** = **Go** + **okada**, the motorbike taxi that gets you anywhere in Salone (Sierra Leone): quick, light, and through any traffic.

`github.com/gokoda/plug/grpc-client` (package `grpcclient`) connects to gRPC services: a connection that works with generated clients and plugs into `app.App`, with request ID and caller propagation, a default deadline, retries of `UNAVAILABLE`, logging, and status codes turned back into `errs` kinds.

```sh
go get github.com/gokoda/plug/grpc-client
```

## Quick start

```go
conn, err := grpcclient.Dial(ctx, cfg.Ledger, grpcclient.WithCaller("payrun")) // PAYRUN_LEDGER_TARGET, …
a.Add(conn)                                                                    // closes on shutdown
ledger := ledgerpb.NewLedgerClient(conn)

bal, err := ledger.GetBalance(ctx, &ledgerpb.GetBalanceRequest{Account: id})
if errs.Is(err, errs.KindNotFound) { … }
if errs.Code(err) == "insufficient_funds" { … } // code and details from a Gokoda grpc-server
```

## Errors

Every call returns `errs` errors, the inverse of grpc-server's mapping: `InvalidArgument`/`OutOfRange` → invalid, `NotFound` → not found, `AlreadyExists`/`Aborted` → conflict, `FailedPrecondition` → precondition, `Unauthenticated`, `PermissionDenied` → forbidden, `ResourceExhausted` → exhausted, `Unavailable`/`DeadlineExceeded` → unavailable, everything else → unknown; `Canceled` → `context.Canceled`. A Gokoda `ErrorInfo` detail supplies the code and details. The status stays reachable with `status.FromError`.

## Every call

- `x-request-id` from `core/meta` and `x-caller` from `WithCaller`, plus anything `WithMetadata` adds (keys you set yourself win).
- A deadline of `TIMEOUT` (10s) for unary calls whose context has none; existing deadlines travel to the server.
- Up to `RETRIES` (2) extra attempts on `UNAVAILABLE` with backoff, and round-robin balancing across resolved addresses.
- One log line: debug when OK, warn when the server failed or couldn't be reached.

## Service discovery

On Kubernetes, Docker Compose and Railway, a DNS target such as `payroll:9090` already reaches every replica, balanced round-robin. Where DNS doesn't reach, add a `core/discovery` registry such as `etcd.Module()` from [`plug/etcd`](../etcd) and use `discovery:///payroll` as the target: the connection watches the `grpc` endpoints payroll's servers registered and balances over them, following instances as they start and stop. Outside a gokoda service, pass `WithResolver(resolver)`. A `discovery:///` target without a resolver fails `Dial`; when the service has no endpoints registered, calls fail with `UNAVAILABLE`.

## Configuration

`TARGET` (required: `host:port`, `dns:///host:port`, or `discovery:///service` with a registry), `TIMEOUT` (10s), `RETRIES` (2; `-1` disables), `KEEPALIVE_TIME` (30s), `KEEPALIVE_TIMEOUT` (10s), `MAX_RECV_MSG_BYTES` (4 MiB), `TLS` (false), `TLS_CA_FILE`, `TLS_SERVER_NAME`.

`Dial` does no I/O and `Start` doesn't wait for the server, so a downstream outage never stops this service from starting.

## License

MIT
