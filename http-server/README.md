# Gokoda http-server

**Gokoda** = **Go** + **okada**, the motorbike taxi that gets you anywhere in Salone (Sierra Leone): quick, light, and through any traffic.

`github.com/gokoda/plug/http-server` (package `httpserver`) runs an HTTP API on the standard library's `ServeMux` as an `app.Component`: routes in groups with their own middleware, graceful shutdown, request IDs, an access log, panic recovery, `/healthz`, `/livez` and `/readyz`, `errs` errors written as JSON, and an OpenAPI 3.1 document built from the routes (`apispec`).

```sh
go get github.com/gokoda/plug/http-server
```

## Quick start

In a gokoda service, a controller registers its routes on the `Engine`:

```go
httpserver.Module(httpserver.WithControllers(&webapi.Controller{})) // HTTP_SERVER_ADDR, …

func (c *Controller) Register(e *httpserver.Engine) {
	router := e.Router().Group("/v1", c.AuthMiddleware)

	router.Post("/payruns", c.create,
		apispec.OperationName[CreatePayRunRequest, PayRunResponse]("Create Pay Run").
			OperationDescription("Creates a new pay run in draft status").
			Tags("PayRuns").
			Status(http.StatusCreated).
			Security("bearerAuth").
			HeaderParam("Idempotency-Key", "string", false, "Unique idempotency key").
			ErrorResponse(http.StatusConflict, "payrun_already_exists", "Pay run already exists for period"),
	)
	router.Get("/payruns/{id}", c.get,
		apispec.OperationName[apispec.NoBody, PayRunResponse]("Get Pay Run").
			Tags("PayRuns").
			PathParam("id", "string", "Pay run ID (e.g. pr_123)"),
	)
}

func (c *Controller) create(w http.ResponseWriter, r *http.Request) error {
	req, err := httpserver.DecodeJSON[CreatePayRunRequest](r) // 400 on bad JSON or Validate() errors
	if err != nil {
		return err
	}
	run, err := c.PayRuns.Create(r.Context(), req.Period)
	if err != nil {
		return err // errs.KindConflict → 409 JSON
	}
	return httpserver.JSON(w, http.StatusCreated, toResponse(run))
}
```

Without gokoda: `e := httpserver.New(cfg, httpserver.WithHealth(a.Health()))`, register routes, then `a.Add(e)`. `httpserver.Server` is still the same type as `Engine`, and `Handle`/`HandleFunc` still take raw `ServeMux` patterns such as `"GET /payruns/{id}"`.

## Routes and groups

```go
root := e.Router()                       // no prefix, no middleware of its own
api := root.Group("/v1", auth)           // /v1/…, through auth
api.Use(audit)                           // routes registered on api from now on
api.Get("/payruns/{id}", c.get)          // GET /v1/payruns/{id}
api.With(httpserver.MaxBody(32<<20)).Post("/uploads", c.upload) // one route with more middleware
admin := api.Group("/admin", requireAdmin)                      // /v1/admin/…, through auth then requireAdmin
api.Handle(http.MethodGet, "/feed", sseHandler)                 // any http.Handler
```

`Get`, `Post`, `Put`, `Patch` and `Delete` take an error-returning `HandlerFunc` and optional route options (`apispec` builders). Paths are `ServeMux` paths: `{id}` is a segment, `{rest...}` the rest of the path, a trailing `/` matches everything below it, and `{$}` the path alone. A group's middleware wraps only its own routes, never `/healthz`, `/livez`, `/readyz` or the OpenAPI document; `WithMiddleware` still wraps everything.

## What every request gets

- **Request ID**: `X-Request-ID` is accepted or generated (`req_…`), echoed in the response, stored with `core/meta` and added to every log line written with the request's context. `X-Caller` is stored as the caller and logged too.
- **Access log**: method, path, status, bytes, duration (errors at error level, probes at debug).
- **Recovery**: a panic becomes a logged `500` with a JSON body.
- **Body limit**: `MAX_BODY_BYTES` (1 MiB by default). `httpserver.MaxBody(n)` sets another limit for the routes it wraps, higher or lower, without changing it elsewhere.
- **Tracing**: a server span named after the route (`GET /v1/payruns/{id}`, or `GET unmatched`) and a duration measurement.

## Errors

A handler returns an error; the `errs` kind picks the status and the body is:

```json
{"error": {"code": "insufficient_funds", "message": "balance too low", "details": {"available": "500"}, "request_id": "req_01J…"}}
```

Errors without a kind are logged with their cause and shown as `internal error`. Unknown routes and wrong methods get JSON `404`/`405` too. `httpserver.Decode(r, &v)` and `httpserver.DecodeJSON[T](r)` read JSON bodies, report malformed ones (and anything after the first JSON value) as `invalid`, and call `Validate()` when the request type has it.

## OpenAPI

Every route is described in an OpenAPI 3.1 document, served at `GET /openapi.yml` (`application/yaml`) and `GET /openapi.json`. Routes without options still appear, with their path parameters and a default response; `apispec` options add the rest:

| Option | |
| --- | --- |
| `apispec.OperationName[Req, Resp](name)`, `apispec.Operation[Req, Resp]()` | the request and response body types; `apispec.NoBody` for none |
| `.Summary`, `.OperationDescription`, `.OperationID`, `.Tags`, `.Deprecated` | the operation's text; the name is the summary and, camel-cased, the operation ID unless set |
| `.Security("bearerAuth")` | schemes from `Config.SecuritySchemes`; `.Security()` alone marks the route public |
| `.PathParam`, `.QueryParam`, `.HeaderParam` | parameters; path parameters are always listed from the path |
| `.Status(201)` | the success status (200, or 204 for `NoBody`) |
| `.Response(202, Accepted{}, "Queued")` | another response |
| `.ErrorResponse(409, "payrun_already_exists", "…")` | an error with its `errs` code, using the standard error body |
| `.MultipartUpload(limits, "…")` | a `multipart/form-data` body read with `httpserver.Files` |

Request and response types become schemas under `#/components/schemas`, named after the Go type and following `encoding/json`: tag names, `-`, embedded structs, `,string`, pointers, slices and maps; `time.Time` is a `date-time` string, and types that marshal as text (`ids.ID`, `uuid.UUID`) are strings. Recursive types refer to themselves. Field tags add detail:

```go
type CreatePayRunRequest struct {
	Period string `json:"period" doc:"Month paid, as YYYY-MM" example:"2026-12" validate:"required,len=7"`
	Notes  string `json:"notes,omitempty" validate:"max=500"`
	Kind   string `json:"kind" enum:"regular,bonus"`
}
```

`doc` (or `description`), `example` and `enum` describe the field; `validate` maps `required`, `min`, `max`, `len`, `gt`, `gte`, `lt`, `lte`, `oneof`, `email`, `url` and `uuid` to JSON Schema. Only `validate:"required"` makes a field required.

The rest of the document comes from `WithOpenAPI`:

```go
httpserver.Module(
	httpserver.WithControllers(&webapi.Controller{}),
	httpserver.WithOptions(httpserver.WithOpenAPI(apispec.Config{
		Title: "Payroll", Version: "1.4.0", // the title defaults to the service's name
		Servers:         []apispec.Server{{URL: "https://api.example.com"}},
		SecuritySchemes: map[string]apispec.SecurityScheme{"bearerAuth": apispec.BearerAuth("JWT")},
	})),
)
```

To export the document in CI without starting the server, build the engine and call `e.WriteOpenAPIFile("openapi.yml")` (JSON for a `.json` path) or `e.OpenAPIYAML()`.

`HTTP_SERVER_API_GENERATION_ENABLED=false` (or `httpserver.WithAPIGeneration(false)`) turns all of it off: routes serve exactly the same, options are ignored and no types are reflected, `/openapi.yml` and `/openapi.json` answer `404`, and `OpenAPIYAML` and `WriteOpenAPIFile` return `apispec.ErrDisabled`.

## CORS and uploads

Set `CORS_ORIGINS` (and `CORS_CREDENTIALS`) to answer browser preflights, or add `httpserver.CORS(cfg)` with `WithMiddleware` for finer control. Browsers may send `Content-Type`, `Authorization`, `Idempotency-Key`, `X-Request-ID` and `X-Caller` by default.

`httpserver.Files(r, limits)` reads multipart uploads with per-file, count and total limits and sniffed content types. Wrap upload routes in `MaxBody` so the body limit fits the upload, and pass the same limits to `MultipartUpload` to document them:

```go
limits := httpserver.FileLimits{MaxFileBytes: 10 << 20, AllowedTypes: []string{"application/pdf"}}
router.With(httpserver.MaxBody(32<<20)).Post("/payslips", c.upload,
	apispec.Operation[apispec.NoBody, UploadResult]().MultipartUpload(limits, "Signed payslips"))
```

## Health

`/healthz` and `/livez` answer `200` while the process serves. `/readyz` serves the registry passed with `WithHealth` (usually `a.Health()`): `503` with the failing checks while a dependency is down or the app is starting or stopping.

## Several engines

`WithConfigPrefix` gives a second engine its own settings, such as an internal admin API next to the public one:

```go
httpserver.Module(httpserver.WithControllers(&webapi.Controller{})),                                     // HTTP_SERVER_*
httpserver.Module(httpserver.WithConfigPrefix("ADMIN_HTTP"), httpserver.WithControllers(&adminapi.Controller{})), // ADMIN_HTTP_*
```

The second engine's component is named `admin-http`, it is injected with `inject:"ADMIN_HTTP"`, and only the default engine registers for discovery.

## Service discovery

When the service provides a `core/discovery` registry (add `etcd.Module()` from [`plug/etcd`](../etcd)), the server registers itself under the service's name with protocol `http` once it is listening, and deregisters first thing on `Stop`, before draining, so clients using `discovery://payroll` base URLs move away before connections close. Outside a gokoda service, pass `WithRegistry(registry, "payroll")`. A failed registration fails `Start`.

The address registered is the listening one, with a wildcard host (`:8080`) replaced by the machine's address: the pod IP on Kubernetes, the container's under Docker. Set `ADVERTISE_ADDR` (a host, or host and port) when others should use another. Without a registry nothing changes: clients reach the server by its DNS name.

## Configuration

With the `HTTP_SERVER_` prefix (or the one `WithConfigPrefix` sets): `ADDR` (`:8080`), `READ_HEADER_TIMEOUT` (10s), `READ_TIMEOUT` (30s), `WRITE_TIMEOUT` (30s), `IDLE_TIMEOUT` (2m), `MAX_BODY_BYTES` (1048576), `TLS_CERT_FILE` and `TLS_KEY_FILE`, `CORS_ORIGINS`, `CORS_CREDENTIALS`, `ADVERTISE_ADDR` for discovery, and `API_GENERATION_ENABLED` (true).

## License

MIT
