// Package es connects a service to Elasticsearch: a client that plugs into
// app.App, typed index helpers, a bulk indexer component, small query
// builders, and errors mapped to errs kinds.
//
//	client, err := es.Open(ctx, cfg.Search)
//	payslips := es.NewIndex[Payslip](client, "payslips")
//	err = payslips.Put(ctx, slip.ID, slip)
//	res, err := payslips.Search(ctx, es.Search{Query: es.Term("employee", id), Sort: es.Desc("paid_at"), Size: 20})
//
// Requests get OpenTelemetry spans through the client's own instrumentation,
// no-ops until github.com/gokoda/plug/telemetry installs a provider.
package es

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	elasticsearch "github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"
	"go.opentelemetry.io/otel"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/log"
)

// Config holds the connection settings. Load it with github.com/gokoda/core/config;
// zero fields get the defaults shown in the tags.
type Config struct {
	Addresses  []string `env:"ADDRESSES" default:"http://localhost:9200"`
	Username   string   `env:"USERNAME"`
	Password   string   `env:"PASSWORD" secret:"true"`
	APIKey     string   `env:"API_KEY" secret:"true"` // overrides username and password
	CACertFile string   `env:"CA_CERT_FILE"`          // PEM to trust for https addresses
	MaxRetries int      `env:"MAX_RETRIES" default:"3"`
	// RequestTimeout bounds each request when the context has no deadline.
	RequestTimeout time.Duration `env:"REQUEST_TIMEOUT" default:"10s"`
}

func (c Config) withDefaults() Config {
	if len(c.Addresses) == 0 {
		c.Addresses = []string{"http://localhost:9200"}
	}
	if c.MaxRetries <= 0 {
		c.MaxRetries = 3
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = 10 * time.Second
	}
	return c
}

// Option configures Open.
type Option func(*Client)

// WithLogger sets the logger (default: log.FromContext of Open's context).
func WithLogger(l *slog.Logger) Option { return func(c *Client) { c.log = l } }

// WithName sets the component and health-check name (default "elasticsearch").
func WithName(name string) Option { return func(c *Client) { c.name = name } }

// Client is an Elasticsearch client. It is an app.Component and a
// health.Checker, and safe for concurrent use.
type Client struct {
	es      *elasticsearch.Client
	timeout time.Duration
	name    string
	log     *slog.Logger
}

// Open creates a client. It connects lazily; Start checks the cluster.
func Open(ctx context.Context, cfg Config, opts ...Option) (*Client, error) {
	cfg = cfg.withDefaults()
	c := &Client{timeout: cfg.RequestTimeout, name: "elasticsearch"}
	for _, o := range opts {
		o(c)
	}
	if c.log == nil {
		c.log = log.FromContext(ctx)
	}
	ec := elasticsearch.Config{
		Addresses:       cfg.Addresses,
		Username:        cfg.Username,
		Password:        cfg.Password,
		APIKey:          cfg.APIKey,
		MaxRetries:      cfg.MaxRetries,
		RetryOnStatus:   []int{502, 503, 504, 429},
		Instrumentation: elasticsearch.NewOpenTelemetryInstrumentation(otel.GetTracerProvider(), false),
	}
	if cfg.CACertFile != "" {
		pem, err := os.ReadFile(cfg.CACertFile)
		if err != nil {
			return nil, errs.Wrap(err, errs.KindInvalid, "es: read CA certificate")
		}
		ec.CACert = pem
	}
	client, err := elasticsearch.NewClient(ec)
	if err != nil {
		return nil, errs.Wrap(err, errs.KindInvalid, "invalid elasticsearch settings")
	}
	c.es = client
	return c, nil
}

// Native returns the go-elasticsearch client, for APIs this package doesn't wrap.
func (c *Client) Native() *elasticsearch.Client { return c.es }

// Name returns the component name.
func (c *Client) Name() string { return c.name }

// Start checks that the cluster answers.
func (c *Client) Start(ctx context.Context) error {
	if err := c.Check(ctx); err != nil {
		return err
	}
	c.log.Info("connected to elasticsearch", "component", c.name)
	return nil
}

// Stop releases idle connections.
func (c *Client) Stop(context.Context) error {
	if t, ok := c.es.Transport.(interface{ CloseIdleConnections() }); ok {
		t.CloseIdleConnections()
	}
	return nil
}

// Check reports whether the cluster is reachable and not red; it makes
// Client a health.Checker.
func (c *Client) Check(ctx context.Context) error {
	var health struct {
		Status string `json:"status"`
	}
	err := c.do(ctx, func(ctx context.Context) (*esapi.Response, error) {
		return c.es.Cluster.Health(c.es.Cluster.Health.WithContext(ctx))
	}, &health)
	if err != nil {
		return err
	}
	if health.Status == "red" {
		return errs.Unavailable("elasticsearch cluster is red")
	}
	return nil
}

// do runs a request with the default timeout, maps errors and decodes a
// successful body into out (if not nil).
func (c *Client) do(ctx context.Context, req func(ctx context.Context) (*esapi.Response, error), out any) error {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.timeout)
		defer cancel()
	}
	res, err := req(ctx)
	if err != nil {
		return transportError(ctx, err)
	}
	defer res.Body.Close()
	if res.IsError() {
		return responseError(res)
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, res.Body)
		return nil
	}
	if err := json.NewDecoder(res.Body).Decode(out); err != nil {
		return errs.Wrap(err, errs.KindUnknown, "unexpected elasticsearch response")
	}
	return nil
}

func transportError(ctx context.Context, err error) error {
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return err
	}
	var netErr net.Error
	if errors.As(err, &netErr) || errors.Is(err, io.EOF) {
		return errs.Wrap(err, errs.KindUnavailable, "elasticsearch unavailable")
	}
	return errs.Wrap(err, errs.KindUnavailable, "elasticsearch request failed")
}

// ResponseError is the cause of an errs error built from an error
// response; use errors.As to reach the Elasticsearch error type and reason.
type ResponseError struct {
	Status int
	Type   string // e.g. "version_conflict_engine_exception"
	Reason string
}

func (e *ResponseError) Error() string {
	return fmt.Sprintf("elasticsearch %d %s: %s", e.Status, e.Type, e.Reason)
}

// responseError maps an error response to an errs kind.
func responseError(res *esapi.Response) error {
	body, _ := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	var parsed struct {
		Error json.RawMessage `json:"error"`
	}
	re := &ResponseError{Status: res.StatusCode}
	if json.Unmarshal(body, &parsed) == nil && len(parsed.Error) > 0 {
		var info struct {
			Type   string `json:"type"`
			Reason string `json:"reason"`
		}
		if json.Unmarshal(parsed.Error, &info) == nil {
			re.Type, re.Reason = info.Type, info.Reason
		} else {
			re.Reason = string(bytes.Trim(parsed.Error, `"`))
		}
	}
	kind, msg := errs.KindUnknown, "elasticsearch request failed"
	switch {
	case res.StatusCode == http.StatusNotFound:
		kind, msg = errs.KindNotFound, "not found"
	case res.StatusCode == http.StatusConflict:
		kind, msg = errs.KindConflict, "conflict"
	case res.StatusCode == http.StatusBadRequest:
		kind, msg = errs.KindInvalid, "invalid search request"
	case res.StatusCode == http.StatusUnauthorized:
		kind, msg = errs.KindUnauthenticated, "elasticsearch rejected the credentials"
	case res.StatusCode == http.StatusForbidden:
		kind, msg = errs.KindForbidden, "elasticsearch denied the request"
	case res.StatusCode == http.StatusTooManyRequests:
		kind, msg = errs.KindExhausted, "elasticsearch is overloaded"
	case res.StatusCode >= 500:
		kind, msg = errs.KindUnavailable, "elasticsearch unavailable"
	}
	return &errs.Error{Kind: kind, Message: msg, Err: re}
}
