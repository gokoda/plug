// Package etcd connects a service to etcd and implements service discovery
// on it: a discovery.Registry where servers announce their endpoints, and a
// discovery.Resolver that clients watch (see github.com/gokoda/core/discovery).
//
// In a gokoda service, the module is all it takes. The gRPC and HTTP
// servers register themselves, and clients reach other services by name:
//
//	gokoda.New("search").Modules(
//		etcd.Module(), // ETCD_ENDPOINTS=etcd:2379
//		grpcserver.Module(…),
//		grpcclient.Module("PAYROLL", payrollv1.NewPayrollServiceClient), // PAYROLL_GRPC_TARGET=discovery:///payroll
//	)
//
// Endpoints are stored under <Prefix>/<service>/<protocol>/<instance ID> as
// JSON, attached to one lease per client with TTL. The client keeps the
// lease alive; if the process dies, etcd drops its endpoints when the TTL
// runs out, and on Stop it revokes the lease so they go at once. If the
// lease is lost (etcd unreachable for longer than the TTL), the client
// takes a new one and registers its endpoints again.
package etcd

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/log"
)

// Config holds the connection settings. Load it with github.com/gokoda/core/config;
// zero fields get the defaults shown in the tags.
type Config struct {
	Endpoints   []string      `env:"ENDPOINTS" default:"localhost:2379"` // comma-separated members, host:port or URLs
	Username    string        `env:"USERNAME"`
	Password    string        `env:"PASSWORD" secret:"true"`
	TLS         bool          `env:"TLS"`           // use TLS (system roots unless TLSCAFile is set)
	TLSCAFile   string        `env:"TLS_CA_FILE"`   // PEM bundle of trusted CAs
	TLSCertFile string        `env:"TLS_CERT_FILE"` // client certificate, with TLSKeyFile
	TLSKeyFile  string        `env:"TLS_KEY_FILE"`
	DialTimeout time.Duration `env:"DIAL_TIMEOUT" default:"5s"`
	Prefix      string        `env:"PREFIX" default:"/gokoda/services"` // where endpoints are kept
	TTL         time.Duration `env:"TTL" default:"10s"`                 // how long a dead instance's endpoints stay
}

func (c Config) withDefaults() Config {
	if len(c.Endpoints) == 0 {
		c.Endpoints = []string{"localhost:2379"}
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = 5 * time.Second
	}
	if c.Prefix == "" {
		c.Prefix = "/gokoda/services"
	}
	c.Prefix = "/" + strings.Trim(c.Prefix, "/")
	if c.TTL <= 0 {
		c.TTL = 10 * time.Second
	}
	if c.TTL < 2*time.Second {
		c.TTL = 2 * time.Second // etcd leases are kept alive at a third of the TTL
	}
	return c
}

// Option configures a Client.
type Option func(*Client)

// WithLogger sets the logger (default: log.FromContext of Open's context).
func WithLogger(l *slog.Logger) Option { return func(c *Client) { c.log = l } }

// WithName sets the component name (default "etcd").
func WithName(name string) Option { return func(c *Client) { c.name = name } }

// Client is an etcd connection and a discovery.Registry and
// discovery.Resolver on it. It is a component: Start connects, Stop
// withdraws this process's endpoints and closes, and it is a health check.
type Client struct {
	cfg  Config
	name string
	log  *slog.Logger
	tls  *tls.Config
	cli  *clientv3.Client

	mu         sync.Mutex
	lease      clientv3.LeaseID // 0 until the first Register
	registered map[string]discovery.Endpoint
	stopLease  context.CancelFunc
	leaseDone  chan struct{}
}

var (
	_ discovery.Registry = (*Client)(nil)
	_ discovery.Resolver = (*Client)(nil)
)

// Open checks cfg and returns a client; it connects when started.
func Open(ctx context.Context, cfg Config, opts ...Option) (*Client, error) {
	cfg = cfg.withDefaults()
	c := &Client{cfg: cfg, name: "etcd", registered: map[string]discovery.Endpoint{}}
	for _, o := range opts {
		o(c)
	}
	if c.log == nil {
		c.log = log.FromContext(ctx)
	}
	for _, e := range cfg.Endpoints {
		if strings.TrimSpace(e) == "" {
			return nil, errs.Invalid("etcd: empty endpoint in %q", strings.Join(cfg.Endpoints, ","))
		}
	}
	if cfg.TLS || cfg.TLSCAFile != "" || cfg.TLSCertFile != "" {
		t, err := tlsConfig(cfg)
		if err != nil {
			return nil, err
		}
		c.tls = t
	}
	return c, nil
}

func tlsConfig(cfg Config) (*tls.Config, error) {
	t := &tls.Config{MinVersion: tls.VersionTLS12}
	if cfg.TLSCAFile != "" {
		pem, err := os.ReadFile(cfg.TLSCAFile)
		if err != nil {
			return nil, errs.Wrap(err, errs.KindInvalid, "etcd: read TLS CA file")
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errs.Invalid("etcd: no certificates in %s", cfg.TLSCAFile)
		}
		t.RootCAs = pool
	}
	if cfg.TLSCertFile != "" || cfg.TLSKeyFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.TLSCertFile, cfg.TLSKeyFile)
		if err != nil {
			return nil, errs.Wrap(err, errs.KindInvalid, "etcd: load TLS key pair")
		}
		t.Certificates = []tls.Certificate{cert}
	}
	return t, nil
}

// Name returns the component name.
func (c *Client) Name() string { return c.name }

// Start connects and checks that etcd answers within DialTimeout.
func (c *Client) Start(ctx context.Context) error {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   c.cfg.Endpoints,
		Username:    c.cfg.Username,
		Password:    c.cfg.Password,
		TLS:         c.tls,
		DialTimeout: c.cfg.DialTimeout,
		Logger:      zap.NewNop(),
	})
	if err != nil {
		return errs.Wrap(err, errs.KindUnavailable, "cannot connect to etcd at %s", strings.Join(c.cfg.Endpoints, ","))
	}
	c.cli = cli
	if err := c.ping(ctx); err != nil {
		_ = cli.Close()
		c.cli = nil
		return errs.Wrap(err, errs.KindUnavailable, "cannot reach etcd at %s", strings.Join(c.cfg.Endpoints, ","))
	}
	c.log.Info("connected to etcd", "component", c.name, "endpoints", strings.Join(c.cfg.Endpoints, ","))
	return nil
}

func (c *Client) ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.DialTimeout)
	defer cancel()
	_, err := c.cli.Get(ctx, c.cfg.Prefix+"/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	return err
}

// Stop revokes the lease, so this process's endpoints disappear at once,
// and closes the connection.
func (c *Client) Stop(ctx context.Context) error {
	if c.cli == nil {
		return nil
	}
	c.mu.Lock()
	stop, done := c.stopLease, c.leaseDone
	c.mu.Unlock()
	if stop != nil { // first, so a re-registration in progress gives up
		stop()
		<-done
	}
	c.mu.Lock()
	lease := c.lease
	c.lease, c.registered, c.stopLease = 0, map[string]discovery.Endpoint{}, nil
	c.mu.Unlock()
	if lease != 0 {
		if _, err := c.cli.Revoke(ctx, lease); err != nil {
			c.log.Warn("could not revoke the etcd lease; its endpoints expire with it", "component", c.name, "err", err)
		}
	}
	return c.cli.Close()
}

// Check reports whether etcd answers, for health checks.
func (c *Client) Check(ctx context.Context) error {
	if c.cli == nil {
		return errs.Unavailable("etcd is not connected")
	}
	if err := c.ping(ctx); err != nil {
		return errs.Wrap(err, errs.KindUnavailable, "etcd does not answer")
	}
	return nil
}

// Raw returns the underlying etcd client, for anything this package doesn't
// cover. It is nil until Start.
func (c *Client) Raw() *clientv3.Client { return c.cli }
