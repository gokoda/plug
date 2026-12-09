package httpserver

import (
	"net/http"
	"slices"
	"strings"

	"github.com/gokoda/plug/http-server/apispec"
)

// Middleware wraps a handler, such as authentication for a group of routes.
type Middleware = func(http.Handler) http.Handler

// RouteOption describes a route for the OpenAPI document. An
// *apispec.OperationBuilder is one:
//
//	router.Get("/payruns/{id}", c.get, apispec.OperationName[apispec.NoBody, PayRun]("Get Pay Run"))
//
// Options are ignored when API generation is disabled.
type RouteOption interface {
	ApplyRoute(r *apispec.Route)
}

// Router registers routes under a path prefix, wrapped in its middleware.
// Get one from Engine.Router, and derive others with Group and With:
//
//	api := e.Router().Group("/v1", auth)
//	api.Get("/payruns/{id}", c.get)                                 // GET /v1/payruns/{id}, through auth
//	api.With(httpserver.MaxBody(32<<20)).Post("/uploads", c.upload) // auth, then a larger body limit
//
// Paths are ServeMux paths: {name} matches a segment, {rest...} the rest
// of the path, a trailing slash matches everything below it, and {$}
// only the path itself. A router's middleware wraps only the routes
// registered through it and the routers derived from it, never the
// engine's /healthz, /livez, /readyz and OpenAPI routes.
type Router struct {
	e      *Engine
	prefix string
	mw     []Middleware
}

// Router returns the engine's root router: no prefix, no middleware of its
// own (WithMiddleware still wraps everything).
func (e *Engine) Router() *Router { return e.root }

// Group returns a router for routes under prefix, wrapped in r's
// middleware and then mw. Changes to it don't affect r.
func (r *Router) Group(prefix string, mw ...Middleware) *Router {
	return &Router{e: r.e, prefix: joinPaths(r.prefix, prefix), mw: append(slices.Clone(r.mw), mw...)}
}

// With returns a router with the same prefix and mw added, for one route
// or a few: r.With(limit).Post("/uploads", c.upload).
func (r *Router) With(mw ...Middleware) *Router { return r.Group("", mw...) }

// Use adds middleware to the routes registered on r from now on, and to
// routers derived from it afterwards. The first one given runs first.
func (r *Router) Use(mw ...Middleware) { r.mw = append(r.mw, mw...) }

// Prefix returns the path prefix r's routes are registered under.
func (r *Router) Prefix() string { return r.prefix }

// Get registers h for GET requests to path, under r's prefix.
func (r *Router) Get(path string, h HandlerFunc, opts ...RouteOption) {
	r.Handle(http.MethodGet, path, h, opts...)
}

// Post registers h for POST requests to path.
func (r *Router) Post(path string, h HandlerFunc, opts ...RouteOption) {
	r.Handle(http.MethodPost, path, h, opts...)
}

// Put registers h for PUT requests to path.
func (r *Router) Put(path string, h HandlerFunc, opts ...RouteOption) {
	r.Handle(http.MethodPut, path, h, opts...)
}

// Patch registers h for PATCH requests to path.
func (r *Router) Patch(path string, h HandlerFunc, opts ...RouteOption) {
	r.Handle(http.MethodPatch, path, h, opts...)
}

// Delete registers h for DELETE requests to path.
func (r *Router) Delete(path string, h HandlerFunc, opts ...RouteOption) {
	r.Handle(http.MethodDelete, path, h, opts...)
}

// Handle registers any handler for method ("" for every method) and path,
// under r's prefix and wrapped in r's middleware. Like ServeMux, it panics
// if the pattern is invalid or already registered.
func (r *Router) Handle(method, path string, h http.Handler, opts ...RouteOption) {
	full := joinPaths(r.prefix, path)
	for i := len(r.mw) - 1; i >= 0; i-- {
		h = r.mw[i](h)
	}
	pattern := full
	if method != "" {
		pattern = method + " " + full
	}
	r.e.mux.Handle(pattern, h)
	r.e.document(method, full, opts)
}

// joinPaths joins a prefix and a path with one slash between them,
// keeping a trailing slash of the path: ("/v1", "payruns/") → "/v1/payruns/".
func joinPaths(prefix, path string) string {
	if path == "" {
		if prefix == "" {
			return "/"
		}
		return prefix
	}
	joined := strings.TrimRight(prefix, "/") + "/" + strings.TrimLeft(path, "/")
	if !strings.HasPrefix(joined, "/") {
		joined = "/" + joined
	}
	return joined
}
