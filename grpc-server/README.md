# Gokoda grpc-server

**Gokoda** = **Go** + **okada**, the motorbike taxi that gets you anywhere in Salone (Sierra Leone): quick, light, and through any traffic.

`github.com/gokoda/plug/grpc-server` (package `grpcserver`) runs gRPC services as an `app.Component`, with interceptors for request IDs, logging, panic recovery and `errs` → status codes, a pluggable auth hook, and the standard gRPC health service fed by the app's health registry.

```sh
go get github.com/gokoda/plug/grpc-server
```

## Quick start

```go
srv := grpcserver.New(cfg.GRPC,                 // PAYRUN_GRPC_ADDR, …
	grpcserver.WithHealth(a.Health()),
	grpcserver.WithAuth(checkPermission))       // func(ctx, fullMethod) (context.Context, error)
srv.Register(func(s *grpc.Server) {
	payrunpb.RegisterPayRunServiceServer(s, handler)
})
a.Add(srv)                                      // GracefulStop within the app's stop deadline
```

## Errors

Handlers return `errs` errors. The kind picks the code, the safe message becomes the status message, and the `errs` code and details travel in a `google.rpc.ErrorInfo` detail (domain `gokoda`), so the Gokoda gRPC client rebuilds the same error.

| `errs` kind | gRPC code |
| --- | --- |
| invalid | `InvalidArgument` |
| not found | `NotFound` |
| conflict | `AlreadyExists` |
| precondition | `FailedPrecondition` |
| unauthenticated / forbidden | `Unauthenticated` / `PermissionDenied` |
| exhausted | `ResourceExhausted` |
| unavailable | `Unavailable` |
| anything else | `Internal` "internal error" (cause logged) |

Context cancellation and deadlines map to `Canceled` and `DeadlineExceeded`; a `status.Error` returned by a handler passes through unchanged.

## Interceptors

Outermost first, for unary and streaming calls: request metadata (`x-request-id` accepted or generated and echoed in response headers, `x-caller` read, both stored with `core/meta` and added to log lines) → one access log line per call → errors to statuses → panic recovery → the auth hook (skipped for health and reflection) → your interceptors (`WithUnaryInterceptors`, `WithStreamInterceptors`) → the handler.

## Health and reflection

The standard `grpc.health.v1.Health` service answers `Check` and `Watch` from the registry passed with `WithHealth`: the empty service name is the overall status, and each check's name is a service. Reflection is off unless `REFLECTION=true`.

## Service discovery

When the service provides a `core/discovery` registry (add `etcd.Module()` from [`plug/etcd`](../etcd)), the server registers itself under the service's name with protocol `grpc` once it is listening, and deregisters first thing on `Stop`, before draining, so clients using `discovery:///payroll` targets move away before connections close. Outside a gokoda service, pass `WithRegistry(registry, "payroll")`. A failed registration fails `Start`.

The address registered is the listening one, with a wildcard host (`:9090`) replaced by the machine's address: the pod IP on Kubernetes, the container's under Docker. Set `ADVERTISE_ADDR` (a host, or host and port) when others should use another. Without a registry nothing changes: clients reach the server by its DNS name.

## Configuration

`ADDR` (`:9090`), `MAX_RECV_MSG_BYTES` / `MAX_SEND_MSG_BYTES` (4 MiB), `KEEPALIVE_TIME` / `KEEPALIVE_TIMEOUT` (20s), `MAX_CONNECTION_IDLE` (1h), `REFLECTION` (false), `TLS_CERT_FILE` and `TLS_KEY_FILE`, and `ADVERTISE_ADDR` for discovery.

## License

MIT
