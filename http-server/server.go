// Package httpserver runs an HTTP API on the standard library's ServeMux as
// an app.Component: routes in groups with their own middleware, graceful
// shutdown, request IDs, an access log, panic recovery, /healthz, /livez
// and /readyz, errs errors written as JSON, and an OpenAPI 3.1 document
// built from the routes.
//
//	e := httpserver.New(cfg.HTTP, httpserver.WithHealth(a.Health()))
//	api := e.Router().Group("/v1", auth)
//	api.Get("/payruns/{id}", func(w http.ResponseWriter, r *http.Request) error {
//		p, err := payruns.Find(r.Context(), r.PathValue("id"))
//		if err != nil {
//			return err // errs.KindNotFound → 404 with a JSON body
//		}
//		return httpserver.JSON(w, http.StatusOK, p)
//	}, apispec.OperationName[apispec.NoBody, PayRun]("Get Pay Run"))
//	a.Add(e)
//
// Handlers may return an error instead of writing one: its errs kind picks
// the status, and the body is {"error": {"code", "message", "details",
// "request_id"}}. Errors without a kind are logged and shown as "internal
// error". There is no response envelope: write what you mean with JSON.
//
// Every route is described in the OpenAPI document served at /openapi.yml
// and /openapi.json, with what its apispec options add (see package
// apispec). Config.APIGenerationEnabled=false turns that off.
//
// Every request gets an OpenTelemetry server span (continuing the caller's
// traceparent) and an http.server.request.duration measurement; both are
// no-ops until github.com/gokoda/plug/telemetry installs a provider.
//
// Trade-off: the standard ServeMux keeps dependencies at zero and its
// patterns ("POST /payruns/{id}/approve") cover APIs well; for anything
// fancier, pass any http.Handler to Handle.
//
// With WithRegistry (in a gokoda service: whenever the service provides a
// discovery.Registry, such as plug/etcd's), the server registers its
// address under the service's name once it is listening and deregisters
// first thing on Stop, so clients using discovery:// base URLs find it.
package httpserver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/health"
	"github.com/gokoda/core/log"
	"github.com/gokoda/plug/http-server/apispec"
)

// Config holds the server settings. Load it with github.com/gokoda/core/config;
// zero fields get the defaults shown in the tags.
type Config struct {
	Addr              string        `env:"ADDR" default:":8080"`
	ReadHeaderTimeout time.Duration `env:"READ_HEADER_TIMEOUT" default:"10s"`
	ReadTimeout       time.Duration `env:"READ_TIMEOUT" default:"30s"`
	WriteTimeout      time.Duration `env:"WRITE_TIMEOUT" default:"30s"`
	IdleTimeout       time.Duration `env:"IDLE_TIMEOUT" default:"2m"`
	MaxBodyBytes      int64         `env:"MAX_BODY_BYTES" default:"1048576"` // request bodies above this are rejected
	TLSCertFile       string        `env:"TLS_CERT_FILE"`                    // serve TLS when both files are set
	TLSKeyFile        string        `env:"TLS_KEY_FILE"`
	// CORSOrigins turns on CORS for these browser origins ("*" for any);
	// see CORS for finer control.
	CORSOrigins     []string `env:"CORS_ORIGINS"`
	CORSCredentials bool     `env:"CORS_CREDENTIALS"` // allow cookies from those origins
	// AdvertiseAddr is the address registered for discovery ("host:port"
	// or a host, which takes Addr's port). By default it is the listening
	// address, with a wildcard host replaced by this machine's address.
	AdvertiseAddr string `env:"ADVERTISE_ADDR"`
	// APIGenerationEnabled builds the OpenAPI document from the routes and
	// serves it at /openapi.yml and /openapi.json. nil (a zero Config) means
	// enabled; false turns it off with no cost to the routes.
	APIGenerationEnabled *bool `env:"API_GENERATION_ENABLED" default:"true"`
}

// isAPIGenerationEnabled reports whether the OpenAPI document is built:
// unless APIGenerationEnabled is set to false.
func (c Config) isAPIGenerationEnabled() bool {
	return c.APIGenerationEnabled == nil || *c.APIGenerationEnabled
}

func (c Config) withDefaults() Config {
	if c.Addr == "" {
		c.Addr = ":8080"
	}
	if c.ReadHeaderTimeout <= 0 {
		c.ReadHeaderTimeout = 10 * time.Second
	}
	if c.ReadTimeout <= 0 {
		c.ReadTimeout = 30 * time.Second
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = 30 * time.Second
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = 2 * time.Minute
	}
	if c.MaxBodyBytes <= 0 {
		c.MaxBodyBytes = 1 << 20
	}
	return c
}

// Option configures an Engine.
type Option func(*Engine)

// WithLogger sets the logger (default: the app's logger from the start
// context, or slog.Default before Start).
func WithLogger(l *slog.Logger) Option { return func(e *Engine) { e.log = l } }

// WithName sets the component name (default "http").
func WithName(name string) Option { return func(e *Engine) { e.name = name } }

// WithHealth serves the registry's report at /readyz. Pass app.Health() so
// readiness follows the app and its components. Without it, /readyz
// reports ready while the server runs.
func WithHealth(r *health.Registry) Option { return func(e *Engine) { e.health = r } }

// WithMiddleware wraps every route, after the built-in request ID, access
// log and recovery middleware. The first one given runs first.
func WithMiddleware(mw ...func(http.Handler) http.Handler) Option {
	return func(e *Engine) { e.middleware = append(e.middleware, mw...) }
}

// WithRegistry registers the server in r as service, protocol
// discovery.ProtocolHTTP, while it runs (see the package documentation).
func WithRegistry(r discovery.Registry, service string) Option {
	return func(e *Engine) { e.registry, e.service = r, service }
}

// WithOpenAPI sets the document's title, version, description, servers and
// security schemes (see apispec.Config). The title defaults to the
// service's name in a gokoda service.
func WithOpenAPI(cfg apispec.Config) Option { return func(e *Engine) { e.openapi = cfg } }

// WithAPIGeneration turns OpenAPI generation on or off, overriding
// Config.APIGenerationEnabled.
func WithAPIGeneration(enabled bool) Option {
	return func(e *Engine) { e.cfg.APIGenerationEnabled = &enabled }
}

// Engine is an HTTP server. Register routes before Start, with Router or,
// for raw ServeMux patterns, Handle and HandleFunc.
type Engine struct {
	cfg        Config
	name       string
	log        *slog.Logger
	health     *health.Registry
	middleware []func(http.Handler) http.Handler
	registry   discovery.Registry
	service    string
	registered *discovery.Endpoint // set by Start when registered
	mux        *http.ServeMux
	root       *Router
	openapi    apispec.Config
	doc        *apispec.Document // nil when API generation is disabled

	srv      *http.Server
	listener net.Listener
	addr     atomic.Pointer[string] // the bound address, set by Start
	done     chan struct{}
}

// Server is the name Engine had before; it is the same type.
type Server = Engine

// New returns a server for cfg. It does not listen until Start.
func New(cfg Config, opts ...Option) *Engine {
	e := &Engine{cfg: cfg.withDefaults(), name: "http", mux: http.NewServeMux()}
	e.root = &Router{e: e}
	for _, o := range opts {
		o(e)
	}
	e.mux.HandleFunc("GET /healthz", e.healthz)
	e.mux.HandleFunc("GET /livez", e.healthz)
	e.mux.HandleFunc("GET /readyz", e.readyz)
	if e.cfg.isAPIGenerationEnabled() {
		if e.openapi.Title == "" {
			e.openapi.Title = e.service
		}
		e.doc = apispec.New(e.openapi)
		e.mux.HandleFunc("GET /openapi.yml", e.serveOpenAPI)
		e.mux.HandleFunc("GET /openapi.json", e.serveOpenAPI)
	}
	return e
}

// Handle registers h for a ServeMux pattern such as "GET /payruns/{id}".
// Patterns that name a method are documented in the OpenAPI document.
func (e *Engine) Handle(pattern string, h http.Handler) {
	e.mux.Handle(pattern, h)
	e.documentPattern(pattern)
}

// document adds a route to the OpenAPI document, applying its options;
// with generation disabled it does nothing.
func (e *Engine) document(method, path string, opts []RouteOption) {
	if e.doc == nil {
		return
	}
	r := apispec.Route{Method: method, Path: path}
	for _, o := range opts {
		o.ApplyRoute(&r)
	}
	e.doc.Add(r)
}

// documentPattern documents a raw ServeMux pattern that names a method.
func (e *Engine) documentPattern(pattern string) {
	if method, path, ok := strings.Cut(pattern, " "); ok {
		e.document(method, strings.TrimSpace(path), nil)
	}
}

// OpenAPIYAML returns the OpenAPI document as YAML, or apispec.ErrDisabled.
// It works without Start, so a test or command can export it.
func (e *Engine) OpenAPIYAML() ([]byte, error) {
	if e.doc == nil {
		return nil, apispec.ErrDisabled
	}
	return e.doc.YAML()
}

// OpenAPIJSON returns the OpenAPI document as JSON, or apispec.ErrDisabled.
func (e *Engine) OpenAPIJSON() ([]byte, error) {
	if e.doc == nil {
		return nil, apispec.ErrDisabled
	}
	return e.doc.JSON()
}

// WriteOpenAPIFile writes the OpenAPI document to path: JSON if it ends in
// .json, YAML otherwise. It returns apispec.ErrDisabled when generation is
// disabled.
func (e *Engine) WriteOpenAPIFile(path string) error {
	write := e.OpenAPIYAML
	if strings.HasSuffix(path, ".json") {
		write = e.OpenAPIJSON
	}
	b, err := write()
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

func (e *Engine) serveOpenAPI(w http.ResponseWriter, r *http.Request) {
	b, ctype := []byte(nil), "application/yaml"
	var err error
	if strings.HasSuffix(r.URL.Path, ".json") {
		b, err = e.OpenAPIJSON()
		ctype = "application/json"
	} else {
		b, err = e.OpenAPIYAML()
	}
	if err != nil {
		Error(w, r, err)
		return
	}
	w.Header().Set("Content-Type", ctype+"; charset=utf-8")
	_, _ = w.Write(b)
}

// HandleFunc registers an error-returning handler for a ServeMux pattern.
// A returned error is written as a JSON error response unless the handler
// already wrote one.
func (e *Engine) HandleFunc(pattern string, h func(w http.ResponseWriter, r *http.Request) error) {
	e.mux.Handle(pattern, HandlerFunc(h))
	e.documentPattern(pattern)
}

// Handler returns the complete handler (middleware and routes), for tests
// with httptest or for mounting elsewhere.
func (e *Engine) Handler() http.Handler {
	var h http.Handler = jsonNotFound(e.mux)
	for i := len(e.middleware) - 1; i >= 0; i-- {
		h = e.middleware[i](h)
	}
	if len(e.cfg.CORSOrigins) > 0 {
		h = CORS(CORSConfig{Origins: e.cfg.CORSOrigins, Credentials: e.cfg.CORSCredentials})(h)
	}
	h = recoverer(h)
	h = accessLog(h)
	h = traced(h)
	h = requestID(h)
	// Outermost, because it adds to the context: a request copied below
	// traced would hide the matched route (Request.Pattern) from it.
	h = limitBody(h, e.cfg.MaxBodyBytes)
	return h
}

// Name returns the component name.
func (e *Engine) Name() string { return e.name }

// Addr returns the address the server listens on, after Start; useful with
// Addr ":0" in tests.
func (e *Engine) Addr() string {
	if a := e.addr.Load(); a != nil {
		return *a
	}
	return ""
}

// Start listens on the configured address and serves in the background. A
// listen error (such as the port being taken) fails Start; a later serve
// error shuts the app down via app.Fail.
func (e *Engine) Start(ctx context.Context) error {
	if e.log == nil {
		e.log = log.FromContext(ctx)
	}
	e.log = e.log.With("component", e.name)
	ln, err := net.Listen("tcp", e.cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", e.cfg.Addr, err)
	}
	e.listener = ln
	bound := ln.Addr().String()
	e.addr.Store(&bound)
	base := log.WithContext(context.WithoutCancel(ctx), e.log)
	e.srv = &http.Server{
		Handler:           e.Handler(),
		ReadHeaderTimeout: e.cfg.ReadHeaderTimeout,
		ReadTimeout:       e.cfg.ReadTimeout,
		WriteTimeout:      e.cfg.WriteTimeout,
		IdleTimeout:       e.cfg.IdleTimeout,
		BaseContext:       func(net.Listener) context.Context { return base },
		ErrorLog:          slog.NewLogLogger(e.log.Handler(), slog.LevelWarn),
	}
	e.done = make(chan struct{})
	go func() {
		defer close(e.done)
		var err error
		if e.cfg.TLSCertFile != "" && e.cfg.TLSKeyFile != "" {
			err = e.srv.ServeTLS(ln, e.cfg.TLSCertFile, e.cfg.TLSKeyFile)
		} else {
			err = e.srv.Serve(ln)
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			app.Fail(ctx, fmt.Errorf("http server: %w", err))
		}
	}()
	e.log.Info("http server listening", "addr", ln.Addr().String())
	if err := e.register(ctx, bound); err != nil {
		_ = e.srv.Close()
		<-e.done
		return err
	}
	return nil
}

// register announces the server in the registry, if it has one.
func (e *Engine) register(ctx context.Context, bound string) error {
	if e.registry == nil {
		return nil
	}
	addr, err := discovery.AdvertiseAddr(e.cfg.AdvertiseAddr, bound)
	if err != nil {
		return err
	}
	ep := discovery.Endpoint{Service: e.service, Protocol: discovery.ProtocolHTTP, ID: discovery.InstanceID(), Addr: addr}
	if err := e.registry.Register(ctx, ep); err != nil {
		return fmt.Errorf("register %s for discovery: %w", e.service, err)
	}
	e.registered = &ep
	return nil
}

// Stop deregisters the server from discovery, stops accepting connections and waits for in-flight requests to
// finish, up to ctx's deadline; then it closes the remaining connections.
func (e *Engine) Stop(ctx context.Context) error {
	if e.srv == nil {
		return nil
	}
	if ep := e.registered; ep != nil { // first, so clients stop picking this server
		if err := e.registry.Deregister(ctx, *ep); err != nil {
			e.log.Warn("could not deregister from discovery", "err", err)
		}
		e.registered = nil
	}
	err := e.srv.Shutdown(ctx)
	if err != nil {
		_ = e.srv.Close()
	}
	<-e.done
	return err
}

func (e *Engine) healthz(w http.ResponseWriter, _ *http.Request) {
	_ = JSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (e *Engine) readyz(w http.ResponseWriter, r *http.Request) {
	if e.health == nil {
		_ = JSON(w, http.StatusOK, health.Report{Status: health.StatusUp, Checks: map[string]health.Result{}})
		return
	}
	rep := e.health.Check(r.Context())
	status := http.StatusOK
	if !rep.OK() {
		status = http.StatusServiceUnavailable
	}
	_ = JSON(w, status, rep)
}
