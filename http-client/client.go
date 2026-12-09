// Package httpclient calls HTTP APIs: JSON in and out with typed helpers,
// retries with backoff for safe requests, request ID propagation, and
// error responses turned back into errs kinds. Each call gets an
// OpenTelemetry client span (the traceparent header carries it to the
// server) and an http.client.request.duration measurement; both are no-ops
// until github.com/gokoda/plug/telemetry installs a provider.
//
//	ledger := httpclient.New(cfg.Ledger) // BaseURL, Timeout, Retries
//	bal, err := httpclient.Get[Balance](ctx, ledger, "/balances/"+id)
//	if errs.Is(err, errs.KindNotFound) { … }
//	tx, err := httpclient.Post[NewTransfer, Transfer](ctx, ledger, "/transfers", req)
//
// A non-2xx response becomes an errs error whose kind comes from the
// status (404 → not found, 409 → conflict, 503 → unavailable …). When the
// server is a Gokoda httpserver, its error code, message and details are
// carried over, so errors keep their meaning across services. Network
// failures are errs.KindUnavailable.
//
// GET, HEAD, OPTIONS, PUT and DELETE requests, and any request with an
// Idempotency-Key header, are retried on network errors, 429 and 502/503/504.
// The client is an app.Component so it can close idle connections, and
// stop watching discovery, on shutdown.
//
// With a discovery.Resolver (WithResolver, or in a gokoda service a registry
// module such as plug/etcd's), a BaseURL of "discovery://ledger" sends each
// attempt to the next of the http endpoints the ledger service registered.
package httpclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/log"
	"github.com/gokoda/core/meta"
	"github.com/gokoda/core/retry"
)

// Config holds the client settings. Load it with github.com/gokoda/core/config;
// zero fields get the defaults shown in the tags.
type Config struct {
	BaseURL          string        `env:"BASE_URL"`              // prefixed to relative paths; discovery://<service> with a resolver
	Timeout          time.Duration `env:"TIMEOUT" default:"10s"` // per attempt
	Retries          int           `env:"RETRIES" default:"2"`   // extra attempts for retryable requests; -1 disables
	MaxResponseBytes int64         `env:"MAX_RESPONSE_BYTES" default:"10485760"`
	MaxIdleConns     int           `env:"MAX_IDLE_CONNS_PER_HOST" default:"16"`
}

func (c Config) withDefaults() Config {
	if c.Timeout <= 0 {
		c.Timeout = 10 * time.Second
	}
	if c.Retries == 0 {
		c.Retries = 2
	}
	if c.Retries < 0 {
		c.Retries = 0
	}
	if c.MaxResponseBytes <= 0 {
		c.MaxResponseBytes = 10 << 20
	}
	if c.MaxIdleConns <= 0 {
		c.MaxIdleConns = 16
	}
	return c
}

// Option configures a Client.
type Option func(*Client)

// WithLogger sets the logger (default: log.FromContext of each call).
func WithLogger(l *slog.Logger) Option { return func(c *Client) { c.log = l } }

// WithName sets the component name (default "http-client").
func WithName(name string) Option { return func(c *Client) { c.name = name } }

// WithHeader adds a header to every request, such as an API key.
func WithHeader(key, value string) Option {
	return func(c *Client) { c.headers.Add(key, value) }
}

// WithCaller sends this service's name as X-Caller on every request.
func WithCaller(service string) Option {
	return func(c *Client) { c.headers.Set(meta.HeaderCaller, service) }
}

// WithTransport replaces the HTTP transport, for proxies, custom TLS or
// tests (see HandlerTransport).
func WithTransport(rt http.RoundTripper) Option { return func(c *Client) { c.transport = rt } }

// WithBackoff sets the wait between retries (default 100ms doubling, up to 2s).
func WithBackoff(b retry.Backoff) Option { return func(c *Client) { c.backoff = b } }

// Client sends HTTP requests. It is safe for concurrent use.
type Client struct {
	cfg       Config
	base      *url.URL
	name      string
	log       *slog.Logger
	headers   http.Header
	transport http.RoundTripper
	backoff   retry.Backoff
	http      *http.Client
	resolver  discovery.Resolver
	lb        balancers
}

// New returns a client for cfg. It panics if cfg.BaseURL is set but is not
// an absolute URL: configuration errors should stop the service at start-up.
func New(cfg Config, opts ...Option) *Client {
	c := &Client{
		cfg:     cfg.withDefaults(),
		name:    "http-client",
		headers: http.Header{},
		backoff: retry.Backoff{Initial: 100 * time.Millisecond, Max: 2 * time.Second, Multiplier: 2, Jitter: 0.2},
	}
	if cfg.BaseURL != "" {
		u, err := url.Parse(strings.TrimSuffix(cfg.BaseURL, "/"))
		if err != nil || u.Scheme == "" || u.Host == "" {
			panic(fmt.Sprintf("httpclient: BaseURL %q is not an absolute URL", cfg.BaseURL))
		}
		c.base = u
	}
	for _, o := range opts {
		o(c)
	}
	if c.base != nil && c.base.Scheme == discoveryScheme && c.resolver == nil {
		panic(fmt.Sprintf("httpclient: BaseURL %q needs a discovery resolver (WithResolver)", cfg.BaseURL))
	}
	if c.transport == nil {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.MaxIdleConnsPerHost = c.cfg.MaxIdleConns
		c.transport = t
	}
	c.http = &http.Client{Transport: c.transport}
	return c
}

// Name returns the component name.
func (c *Client) Name() string { return c.name }

// Start does nothing; the client is ready after New.
func (c *Client) Start(context.Context) error { return nil }

// Stop closes idle connections and stops watching discovery.
func (c *Client) Stop(context.Context) error {
	c.lb.stop()
	c.http.CloseIdleConnections()
	return nil
}

func (c *Client) logger(ctx context.Context) *slog.Logger {
	if c.log != nil {
		return c.log
	}
	return log.FromContext(ctx)
}

// URL resolves path against the base URL. Absolute URLs are returned as is.
func (c *Client) URL(path string) string {
	if c.base == nil || strings.HasPrefix(path, "http://") || strings.HasPrefix(path, "https://") || strings.HasPrefix(path, discoveryScheme+"://") {
		return path
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return c.base.String() + path
}

// Do sends req with the client's headers, request ID propagation, per-attempt
// timeout and retries. It returns the response for any status: only network
// failures are errors (errs.KindUnavailable). The caller must close the body.
func (c *Client) Do(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	for k, vs := range c.headers {
		if req.Header.Get(k) == "" {
			req.Header[k] = vs
		}
	}
	if id := meta.RequestID(ctx); id != "" && req.Header.Get(meta.HeaderRequestID) == "" {
		req.Header.Set(meta.HeaderRequestID, id)
	}
	attempts := 1
	if retryable(req) {
		attempts += c.cfg.Retries
	}
	ctx, span := startSpan(ctx, req)
	defer span.End()
	req = req.WithContext(ctx)
	tries := 0
	var resp *http.Response
	start := time.Now()
	err := retry.Do(ctx, func(ctx context.Context) error {
		tries++
		if resp != nil { // a retried response; drain and close it
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			resp.Body.Close()
			resp = nil
		}
		attempt, err := c.attempt(ctx, req)
		if err != nil {
			return err
		}
		resp = attempt
		if retryStatus(resp.StatusCode) {
			return errs.Unavailable("%s %s answered %d", req.Method, req.URL.Redacted(), resp.StatusCode)
		}
		return nil
	}, retry.Attempts(attempts), retry.WithBackoff(c.backoff), retry.If(func(err error) bool {
		return errs.Is(err, errs.KindUnavailable)
	}))
	endSpan(ctx, span, req, resp, err, tries, start)
	if resp != nil {
		// The last attempt's response is returned even when its status asked
		// for a retry; the caller decides what a 503 means.
		c.logger(ctx).Debug("http call", "method", req.Method, "url", req.URL.Redacted(),
			"status", resp.StatusCode, "took", time.Since(start))
		return resp, nil
	}
	c.logger(ctx).Warn("http call failed", "method", req.Method, "url", req.URL.Redacted(), "err", err, "took", time.Since(start))
	return nil, err
}

// attempt sends one try of req with the per-attempt timeout. The response
// body stays readable after attempt returns: the timeout is cancelled when
// the body is closed.
func (c *Client) attempt(ctx context.Context, req *http.Request) (*http.Response, error) {
	actx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	r := req.Clone(actx)
	if r.URL.Scheme == discoveryScheme {
		if err := c.route(actx, r); err != nil {
			cancel()
			return nil, err
		}
	}
	if req.GetBody != nil {
		body, err := req.GetBody()
		if err != nil {
			cancel()
			return nil, err
		}
		r.Body = body
	}
	resp, err := c.http.Do(r)
	if err != nil {
		cancel()
		if ctx.Err() != nil {
			return nil, ctx.Err() // the caller gave up; don't retry
		}
		return nil, errs.Wrap(err, errs.KindUnavailable, "%s %s failed", req.Method, req.URL.Redacted())
	}
	resp.Body = &cancelOnClose{ReadCloser: resp.Body, cancel: cancel}
	return resp, nil
}

type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}

func retryable(req *http.Request) bool {
	if req.Body != nil && req.Body != http.NoBody && req.GetBody == nil {
		return false // the body can't be replayed
	}
	switch req.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodPut, http.MethodDelete:
		return true
	}
	return req.Header.Get("Idempotency-Key") != ""
}

func retryStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

// Send builds a request for method and path (resolved against the base
// URL), encodes body as JSON unless it is nil, sends it, and decodes a 2xx
// JSON response into Resp. Use it for methods the helpers below don't
// cover, or to add headers with mods.
func Send[Resp any](ctx context.Context, c *Client, method, path string, body any, mods ...func(*http.Request)) (Resp, error) {
	var zero Resp
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return zero, errs.Wrap(err, errs.KindInvalid, "cannot encode the request body")
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.URL(path), rd)
	if err != nil {
		return zero, errs.Wrap(err, errs.KindInvalid, "invalid request %s %s", method, path)
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for _, m := range mods {
		m(req)
	}
	resp, err := c.Do(req)
	if err != nil {
		return zero, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, c.cfg.MaxResponseBytes+1))
	if err != nil {
		return zero, errs.Wrap(err, errs.KindUnavailable, "reading the response of %s %s failed", method, path)
	}
	if int64(len(data)) > c.cfg.MaxResponseBytes {
		return zero, errs.New(errs.KindUnknown, "response of %s %s is larger than %d bytes", method, path, c.cfg.MaxResponseBytes)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return zero, StatusError(resp, data)
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return zero, nil
	}
	var out Resp
	if err := json.Unmarshal(data, &out); err != nil {
		return zero, errs.Wrap(err, errs.KindUnknown, "response of %s %s is not the expected JSON", method, path)
	}
	return out, nil
}

// Get sends a GET and decodes the JSON response.
func Get[Resp any](ctx context.Context, c *Client, path string, mods ...func(*http.Request)) (Resp, error) {
	return Send[Resp](ctx, c, http.MethodGet, path, nil, mods...)
}

// Post sends body as JSON with POST and decodes the JSON response.
func Post[Req, Resp any](ctx context.Context, c *Client, path string, body Req, mods ...func(*http.Request)) (Resp, error) {
	return Send[Resp](ctx, c, http.MethodPost, path, body, mods...)
}

// Put sends body as JSON with PUT and decodes the JSON response.
func Put[Req, Resp any](ctx context.Context, c *Client, path string, body Req, mods ...func(*http.Request)) (Resp, error) {
	return Send[Resp](ctx, c, http.MethodPut, path, body, mods...)
}

// Patch sends body as JSON with PATCH and decodes the JSON response.
func Patch[Req, Resp any](ctx context.Context, c *Client, path string, body Req, mods ...func(*http.Request)) (Resp, error) {
	return Send[Resp](ctx, c, http.MethodPatch, path, body, mods...)
}

// Delete sends a DELETE and decodes the JSON response, if any.
func Delete[Resp any](ctx context.Context, c *Client, path string, mods ...func(*http.Request)) (Resp, error) {
	return Send[Resp](ctx, c, http.MethodDelete, path, nil, mods...)
}

// Header returns a request modifier that sets a header, for the mods
// argument of the helpers:
//
//	httpclient.Post[Req, Resp](ctx, c, "/transfers", req, httpclient.Header("Idempotency-Key", key))
func Header(key, value string) func(*http.Request) {
	return func(r *http.Request) { r.Header.Set(key, value) }
}

// Query returns a request modifier that adds URL query parameters.
func Query(values url.Values) func(*http.Request) {
	return func(r *http.Request) {
		q := r.URL.Query()
		for k, vs := range values {
			for _, v := range vs {
				q.Add(k, v)
			}
		}
		r.URL.RawQuery = q.Encode()
	}
}
