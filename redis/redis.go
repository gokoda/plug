// Package redis connects a service to Redis: a client that plugs into
// app.App and maps errors to errs kinds, behind a small Store interface that
// the cache and idem helpers (and the memredis fake) build on.
//
//	rdb, err := redis.Open(ctx, cfg.Redis)
//	a.Add(rdb)
//	bal, err := cache.GetOrLoad(ctx, rdb, "balance:"+id, time.Minute, loadBalance)
//	tr, err := idem.Do(ctx, rdb, "transfer:"+key, 24*time.Hour, createTransfer)
//
// One address connects to a single server; several connect to a cluster;
// a MasterName connects through Sentinel. Commands get OpenTelemetry spans,
// no-ops until github.com/gokoda/plug/telemetry installs a provider.
package redis

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/log"
)

// Store is what the cache and idem helpers need. *Client and
// *memredis.Store implement it; depend on it in code you unit-test.
type Store interface {
	// Get returns the value of key, or an errs.KindNotFound error.
	Get(ctx context.Context, key string) ([]byte, error)
	// Set stores value under key; ttl 0 means no expiry.
	Set(ctx context.Context, key string, value []byte, ttl time.Duration) error
	// SetNX stores value only if key doesn't exist, and reports whether it did.
	SetNX(ctx context.Context, key string, value []byte, ttl time.Duration) (bool, error)
	// Delete removes keys; missing keys are ignored.
	Delete(ctx context.Context, keys ...string) error
}

// Config holds the connection settings. Load it with github.com/gokoda/core/config;
// zero fields get the defaults shown in the tags.
type Config struct {
	// Addrs is one "host:port" for a single server, several for a cluster,
	// or the sentinels when MasterName is set.
	Addrs        []string      `env:"ADDRS" default:"localhost:6379"`
	MasterName   string        `env:"MASTER_NAME"` // use Sentinel
	Username     string        `env:"USERNAME"`
	Password     string        `env:"PASSWORD" secret:"true"`
	DB           int           `env:"DB"` // single server and Sentinel only
	TLS          bool          `env:"TLS"`
	KeyPrefix    string        `env:"KEY_PREFIX"` // prepended to every key, e.g. "payrun:"
	PoolSize     int           `env:"POOL_SIZE"`  // default 10 per CPU
	MinIdleConns int           `env:"MIN_IDLE_CONNS"`
	DialTimeout  time.Duration `env:"DIAL_TIMEOUT" default:"5s"`
	ReadTimeout  time.Duration `env:"READ_TIMEOUT" default:"3s"`
	WriteTimeout time.Duration `env:"WRITE_TIMEOUT" default:"3s"`
}

func (c Config) withDefaults() Config {
	if len(c.Addrs) == 0 {
		c.Addrs = []string{"localhost:6379"}
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = 5 * time.Second
	}
	if c.ReadTimeout <= 0 {
		c.ReadTimeout = 3 * time.Second
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = 3 * time.Second
	}
	return c
}

// Option configures Open.
type Option func(*Client)

// WithLogger sets the logger (default: log.FromContext of Open's context).
func WithLogger(l *slog.Logger) Option { return func(c *Client) { c.log = l } }

// WithName sets the component and health-check name (default "redis").
func WithName(name string) Option { return func(c *Client) { c.name = name } }

// Client is a Redis connection pool. It is a Store, an app.Component and a
// health.Checker, and safe for concurrent use.
type Client struct {
	rdb    goredis.UniversalClient
	prefix string
	name   string
	log    *slog.Logger
}

var _ Store = (*Client)(nil)

// Open creates a client. It connects lazily; Start checks the connection.
func Open(ctx context.Context, cfg Config, opts ...Option) (*Client, error) {
	cfg = cfg.withDefaults()
	c := &Client{prefix: cfg.KeyPrefix, name: "redis"}
	for _, o := range opts {
		o(c)
	}
	if c.log == nil {
		c.log = log.FromContext(ctx)
	}
	uo := &goredis.UniversalOptions{
		Addrs:        cfg.Addrs,
		MasterName:   cfg.MasterName,
		Username:     cfg.Username,
		Password:     cfg.Password,
		DB:           cfg.DB,
		PoolSize:     cfg.PoolSize,
		MinIdleConns: cfg.MinIdleConns,
		DialTimeout:  cfg.DialTimeout,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	}
	if cfg.TLS {
		uo.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	c.rdb = goredis.NewUniversalClient(uo)
	c.rdb.AddHook(otelHook{})
	return c, nil
}

// Native returns the go-redis client, for commands this package doesn't
// wrap. Keys you pass to it are not prefixed.
func (c *Client) Native() goredis.UniversalClient { return c.rdb }

// Key returns key with the configured prefix, for use with Native.
func (c *Client) Key(key string) string { return c.prefix + key }

// Name returns the component name.
func (c *Client) Name() string { return c.name }

// Start checks that Redis answers.
func (c *Client) Start(ctx context.Context) error {
	if err := c.Check(ctx); err != nil {
		return err
	}
	c.log.Info("connected to redis", "component", c.name)
	return nil
}

// Stop closes the connections.
func (c *Client) Stop(context.Context) error { return c.rdb.Close() }

// Check pings Redis; it makes Client a health.Checker.
func (c *Client) Check(ctx context.Context) error { return Error(c.rdb.Ping(ctx).Err()) }

// Get returns the value of key, or an errs.KindNotFound error.
func (c *Client) Get(ctx context.Context, key string) ([]byte, error) {
	b, err := c.rdb.Get(ctx, c.prefix+key).Bytes()
	if errors.Is(err, goredis.Nil) {
		return nil, errs.NotFound("key %s not found", key)
	}
	return b, Error(err)
}

// Set stores value under key; ttl 0 means no expiry.
func (c *Client) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return Error(c.rdb.Set(ctx, c.prefix+key, value, ttl).Err())
}

// SetNX stores value only if key doesn't exist, and reports whether it did.
func (c *Client) SetNX(ctx context.Context, key string, value []byte, ttl time.Duration) (bool, error) {
	err := c.rdb.SetArgs(ctx, c.prefix+key, value, goredis.SetArgs{Mode: "NX", TTL: ttl}).Err()
	if errors.Is(err, goredis.Nil) {
		return false, nil // NX not met: the key exists
	}
	return err == nil, Error(err)
}

// Delete removes keys; missing keys are ignored.
func (c *Client) Delete(ctx context.Context, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	full := make([]string, len(keys))
	for i, k := range keys {
		full[i] = c.prefix + k
	}
	return Error(c.rdb.Del(ctx, full...).Err())
}

// Error translates a go-redis error into an errs kind: a missing key
// (redis.Nil) is not found; connection failures, timeouts and a full pool
// are unavailable. Context errors and anything else are returned unchanged.
func Error(err error) error {
	switch {
	case err == nil, errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	case errors.Is(err, goredis.Nil):
		return &errs.Error{Kind: errs.KindNotFound, Message: "not found", Err: err}
	case errors.Is(err, goredis.ErrClosed), errors.Is(err, goredis.ErrPoolTimeout), errors.Is(err, goredis.ErrPoolExhausted):
		return &errs.Error{Kind: errs.KindUnavailable, Message: "redis unavailable", Err: err}
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return &errs.Error{Kind: errs.KindUnavailable, Message: "redis unavailable", Err: err}
	}
	return err
}
