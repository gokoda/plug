# Gokoda http-server

**Gokoda** = **Go** + **okada**, the motorbike taxi that gets you anywhere in Salone (Sierra Leone): quick, light, and through any traffic.

`github.com/gokoda/plug/http-server` (package `httpserver`) runs an HTTP API on the standard library's `ServeMux` as an `app.Component`: graceful shutdown, request IDs, an access log, panic recovery, `/healthz` and `/readyz`, and `errs` errors written as JSON.

```sh
go get github.com/gokoda/plug/http-server
```

## Quick start

```go
srv := httpserver.New(cfg.HTTP, httpserver.WithHealth(a.Health())) // PAYRUN_HTTP_ADDR, …
srv.HandleFunc("GET /payruns/{id}", func(w http.ResponseWriter, r *http.Request) error {
	p, err := payruns.Find(r.Context(), r.PathValue("id"))
	if err != nil {
		return err                                   // errs.KindNotFound → 404 JSON
	}
	return httpserver.JSON(w, http.StatusOK, p)
})
a.Add(srv)
```

## What every request gets

- **Request ID**: `X-Request-ID` is accepted or generated (`req_…`), echoed in the response, stored with `core/meta` and added to every log line of the request. `X-Caller` is stored as the caller.
- **Access log**: method, path, status, bytes, duration (errors at error level, probes at debug).
- **Recovery**: a panic becomes a logged `500` with a JSON body.
- **Body limit**: `MAX_BODY_BYTES` (1 MiB by default).

## Errors

A handler returns an error; the `errs` kind picks the status and the body is:

```json
{"error": {"code": "insufficient_funds", "message": "balance too low", "details": {"available": "500"}, "request_id": "req_01J…"}}
```

Errors without a kind are logged with their cause and shown as `internal error`. Unknown routes and wrong methods get JSON `404`/`405` too. `httpserver.Decode` reads JSON bodies, reports malformed ones as `invalid`, and calls `Validate()` when the request type has it.

## CORS and uploads

Set `CORS_ORIGINS` (and `CORS_CREDENTIALS`) to answer browser preflights, or add `httpserver.CORS(cfg)` with `WithMiddleware` for finer control. `httpserver.Files(r, limits)` reads multipart uploads with per-file, count and total limits and sniffed content types.

## Health

`/healthz` answers `200` while the process serves. `/readyz` serves the registry passed with `WithHealth` (usually `a.Health()`): `503` with the failing checks while a dependency is down or the app is starting or stopping.

## Service discovery

When the service provides a `core/discovery` registry (add `etcd.Module()` from [`plug/etcd`](../etcd)), the server registers itself under the service's name with protocol `http` once it is listening, and deregisters first thing on `Stop`, before draining, so clients using `discovery://payroll` base URLs move away before connections close. Outside a gokoda service, pass `WithRegistry(registry, "payroll")`. A failed registration fails `Start`.

The address registered is the listening one, with a wildcard host (`:8080`) replaced by the machine's address: the pod IP on Kubernetes, the container's under Docker. Set `ADVERTISE_ADDR` (a host, or host and port) when others should use another. Without a registry nothing changes: clients reach the server by its DNS name.

## Configuration

`ADDR` (`:8080`), `READ_HEADER_TIMEOUT` (10s), `READ_TIMEOUT` (30s), `WRITE_TIMEOUT` (30s), `IDLE_TIMEOUT` (2m), `MAX_BODY_BYTES` (1048576), `TLS_CERT_FILE` and `TLS_KEY_FILE`, `CORS_ORIGINS`, `CORS_CREDENTIALS`, and `ADVERTISE_ADDR` for discovery.

## License

MIT
