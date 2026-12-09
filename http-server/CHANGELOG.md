# Changelog

All notable changes to `github.com/gokoda/plug/http-server`. Versions follow [semantic versioning](https://semver.org); before v1, a minor version may change the API.

## v0.3.1 (2026-12-09)

### Changed

- The request's logger (`log.FromContext`) carries `request_id` and `caller`, so lines logged without the request's context have them too. Requires core v0.7.1, whose `log` writes a key once when both the logger and the context carry it.

## v0.3.0 (2026-12-09)

### Added

- `Engine`, the new name of `Server`; `httpserver.Server` remains as an alias, so existing code compiles unchanged. `Controller.Register` takes an `*Engine` (the same type).
- `Engine.Router()` and `Router`: `Group(prefix, mw...)`, `Use`, `With`, and `Get`, `Post`, `Put`, `Patch`, `Delete` and `Handle(method, path, h)`, each taking optional `RouteOption`s. A router's middleware wraps only its own routes, never the health or OpenAPI routes. `Middleware` names `func(http.Handler) http.Handler`.
- OpenAPI 3.1 generation with the new `apispec` package: every route is documented, and `apispec.OperationName[Req, Resp](name)` / `apispec.Operation[Req, Resp]()` builders add summaries, tags, security, parameters, statuses, extra and error responses and multipart uploads. Request and response types are reflected into JSON Schemas (json tags, embedded structs, time.Time, text-marshalling types, recursion; `doc`, `description`, `example`, `enum` and `validate` tags). The document is served at `GET /openapi.yml` and `GET /openapi.json`, and returned by `Engine.OpenAPIYAML`, `OpenAPIJSON` and `WriteOpenAPIFile` without starting the server. `WithOpenAPI(apispec.Config)` sets the title (the service's name by default), version, description, servers and security schemes.
- `Config.APIGenerationEnabled` (`HTTP_SERVER_API_GENERATION_ENABLED`, default true) and `WithAPIGeneration(bool)`: when off, route options are ignored and nothing is reflected, the document routes aren't registered, and the export methods return `apispec.ErrDisabled`.
- `GET /livez`, the same as `/healthz`.
- `MaxBody(n)`: a per-route body limit, higher or lower than `MaxBodyBytes`, for upload routes.
- `DecodeJSON[T](r)`.
- `WithConfigPrefix(prefix)` for `Module`, so a service can run several engines (such as `ADMIN_HTTP_*` next to `HTTP_SERVER_*`); the extra ones are named values and don't register for discovery.

### Changed

- `Decode` rejects a body with anything after its JSON value (`invalid_json`).
- CORS: `X-Caller` is allowed by default, and `Vary: Origin` is only sent when the answer depends on the origin (not with `"*"`).
- Spans of requests that match no route are named `"<METHOD> unmatched"` instead of the bare method.
- `FileLimits` is now an alias of `apispec.FileLimits`, so the same limits document an upload route; its fields are unchanged.
- Requires core v0.7.0 (was v0.6.0) for pointer fields in `config`.

## v0.2.0 (2026-12-09)

### Added

- Service discovery: with `WithRegistry(r, service)`, or in a gokoda service whenever it provides a `core/discovery.Registry` (such as `plug/etcd`'s), the server registers its address under the service's name with protocol `http` once it is listening, and deregisters at the start of `Stop`, before draining. A failed registration fails `Start`.
- `Config.AdvertiseAddr` (`HTTP_SERVER_ADVERTISE_ADDR`): the address to register, when it isn't the listening one with a wildcard host replaced by the machine's address.

### Changed

- Requires core v0.6.0 (was v0.3.0) for `core/discovery`.

## v0.1.1 (2026-12-07)

### Changed

- Requires core v0.3.0 (was v0.1.0); no API change. Services get core's pretty terminal logs and start-up banner.

## v0.1.0 (2026-12-06)

First release.

`github.com/gokoda/plug/http-server` (package `httpserver`) runs an HTTP API on the standard library's `ServeMux` as an `app.Component`: graceful shutdown, request IDs, an access log, panic recovery, `/healthz` and `/readyz`, and `errs` errors written as JSON.
