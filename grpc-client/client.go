// Package grpcclient connects to gRPC services: a connection that works
// with generated clients and plugs into app.App, with request ID and caller
// propagation, a default deadline, retries of UNAVAILABLE, logging, and
// status codes turned back into errs kinds.
//
//	conn, err := grpcclient.Dial(ctx, cfg.Ledger, grpcclient.WithCaller("payrun"))
//	a.Add(conn) // closes on shutdown
//	ledger := ledgerpb.NewLedgerClient(conn)
//	bal, err := ledger.GetBalance(ctx, &ledgerpb.GetBalanceRequest{Account: id})
//	if errs.Is(err, errs.KindNotFound) { … }
//
// Every error a call returns is an errs error: the kind comes from the
// status code, and when the server is a gokoda grpcserver, the errs code and
// details come back from its ErrorInfo detail. The original status stays
// reachable with status.FromError or errors.As.
//
// Targets are gRPC targets such as "ledger:9090", resolved by DNS. With a
// discovery.Resolver (WithResolver, or in a gokoda service a registry
// module such as plug/etcd's), "discovery:///ledger" reaches the endpoints
// the ledger service registered instead, following them as they change.
package grpcclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"

	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/log"
)

// Config holds the connection settings. Load it with github.com/gokoda/core/config;
// zero fields get the defaults shown in the tags.
type Config struct {
	// Target is a gRPC target: "ledger:9090", "dns:///ledger.internal:9090",
	// or "discovery:///ledger" with a discovery.Resolver.
	Target           string        `env:"TARGET" required:"true"`
	Timeout          time.Duration `env:"TIMEOUT" default:"10s"` // deadline for unary calls whose context has none
	Retries          int           `env:"RETRIES" default:"2"`   // extra attempts on UNAVAILABLE; -1 disables
	KeepaliveTime    time.Duration `env:"KEEPALIVE_TIME" default:"30s"`
	KeepaliveTimeout time.Duration `env:"KEEPALIVE_TIMEOUT" default:"10s"`
	MaxRecvMsgBytes  int           `env:"MAX_RECV_MSG_BYTES" default:"4194304"`
	TLS              bool          `env:"TLS"`             // use TLS (system roots unless TLSCAFile is set)
	TLSCAFile        string        `env:"TLS_CA_FILE"`     // PEM bundle of trusted CAs
	TLSServerName    string        `env:"TLS_SERVER_NAME"` // overrides the name checked in the certificate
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
	if c.Retries > 4 {
		c.Retries = 4 // gRPC caps attempts at 5
	}
	if c.KeepaliveTime <= 0 {
		c.KeepaliveTime = 30 * time.Second
	}
	if c.KeepaliveTimeout <= 0 {
		c.KeepaliveTimeout = 10 * time.Second
	}
	if c.MaxRecvMsgBytes <= 0 {
		c.MaxRecvMsgBytes = 4 << 20
	}
	return c
}

// Option configures Dial.
type Option func(*options)

type options struct {
	log      *slog.Logger
	name     string
	caller   string
	metadata func(ctx context.Context) metadata.MD
	unary    []grpc.UnaryClientInterceptor
	stream   []grpc.StreamClientInterceptor
	dial     []grpc.DialOption
	resolver discovery.Resolver
}

// WithLogger sets the logger (default: log.FromContext of each call).
func WithLogger(l *slog.Logger) Option { return func(o *options) { o.log = l } }

// WithName sets the component name (default "grpc-client:" + the target).
func WithName(name string) Option { return func(o *options) { o.name = name } }

// WithCaller sends this service's name as x-caller on every call.
func WithCaller(service string) Option { return func(o *options) { o.caller = service } }

// WithMetadata adds metadata to every call, computed from the call's
// context: for example, forwarding the end user's token from incoming
// metadata. Keys already present in the outgoing context win.
func WithMetadata(fn func(ctx context.Context) metadata.MD) Option {
	return func(o *options) { o.metadata = fn }
}

// WithUnaryInterceptors adds interceptors that run inside the built-in ones.
func WithUnaryInterceptors(in ...grpc.UnaryClientInterceptor) Option {
	return func(o *options) { o.unary = append(o.unary, in...) }
}

// WithStreamInterceptors adds stream interceptors that run inside the built-in ones.
func WithStreamInterceptors(in ...grpc.StreamClientInterceptor) Option {
	return func(o *options) { o.stream = append(o.stream, in...) }
}

// WithDialOptions adds raw grpc.DialOptions (credentials, a custom
// resolver, a dialer for tests), applied after the ones built from Config.
func WithDialOptions(opts ...grpc.DialOption) Option {
	return func(o *options) { o.dial = append(o.dial, opts...) }
}

// Conn is a client connection. Pass it to generated constructors such as
// pb.NewLedgerClient; it is safe for concurrent use and should be shared.
type Conn struct {
	*grpc.ClientConn
	name string
}

// Dial creates a connection to cfg.Target. Like grpc.NewClient it does no
// I/O: it connects on the first call or on Start, and reconnects with
// backoff when the server goes away. ctx is not used for connecting.
func Dial(_ context.Context, cfg Config, opts ...Option) (*Conn, error) {
	if cfg.Target == "" {
		return nil, errs.Invalid("grpcclient: Target is required")
	}
	cfg = cfg.withDefaults()
	o := options{name: "grpc-client:" + cfg.Target}
	for _, fn := range opts {
		fn(&o)
	}
	creds, err := transportCredentials(cfg)
	if err != nil {
		return nil, err
	}
	if isDiscovery(cfg.Target) && o.resolver == nil {
		return nil, errs.Invalid("grpcclient: target %q needs a discovery resolver: add a registry module such as etcd.Module(), or pass WithResolver", cfg.Target)
	}
	c := &caller{cfg: cfg, o: o}
	dopts := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultServiceConfig(serviceConfig(cfg.Retries)),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                cfg.KeepaliveTime,
			Timeout:             cfg.KeepaliveTimeout,
			PermitWithoutStream: true,
		}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(cfg.MaxRecvMsgBytes)),
		grpc.WithChainUnaryInterceptor(append([]grpc.UnaryClientInterceptor{c.unary}, o.unary...)...),
		grpc.WithChainStreamInterceptor(append([]grpc.StreamClientInterceptor{c.stream}, o.stream...)...),
	}
	if o.resolver != nil {
		dopts = append(dopts, grpc.WithResolvers(discoveryBuilder{r: o.resolver}))
	}
	cc, err := grpc.NewClient(cfg.Target, append(dopts, o.dial...)...)
	if err != nil {
		return nil, errs.Wrap(err, errs.KindInvalid, "grpcclient: invalid target %q", cfg.Target)
	}
	return &Conn{ClientConn: cc, name: o.name}, nil
}

// Name returns the component name.
func (c *Conn) Name() string { return c.name }

// Start begins connecting in the background without waiting: a downstream
// service being down must not stop this one from starting.
func (c *Conn) Start(context.Context) error {
	c.Connect()
	return nil
}

// Stop closes the connection, failing calls still in flight.
func (c *Conn) Stop(context.Context) error {
	if err := c.Close(); err != nil && !errors.Is(err, grpc.ErrClientConnClosing) {
		return err
	}
	return nil
}

// serviceConfig balances calls round-robin over the resolved addresses
// and retries UNAVAILABLE (the server didn't take the call) with backoff.
func serviceConfig(retries int) string {
	sc := `{"loadBalancingConfig":[{"round_robin":{}}]`
	if retries > 0 {
		sc += fmt.Sprintf(`,"methodConfig":[{"name":[{}],"retryPolicy":{"maxAttempts":%d,`+
			`"initialBackoff":"0.1s","maxBackoff":"1s","backoffMultiplier":2,"retryableStatusCodes":["UNAVAILABLE"]}}]`, retries+1)
	}
	return sc + "}"
}

func transportCredentials(cfg Config) (credentials.TransportCredentials, error) {
	if !cfg.TLS {
		return insecure.NewCredentials(), nil
	}
	tc := &tls.Config{ServerName: cfg.TLSServerName, MinVersion: tls.VersionTLS12}
	if cfg.TLSCAFile != "" {
		pem, err := os.ReadFile(cfg.TLSCAFile)
		if err != nil {
			return nil, errs.Wrap(err, errs.KindInvalid, "grpcclient: read TLS CA file")
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errs.Invalid("grpcclient: no certificates in %s", cfg.TLSCAFile)
		}
		tc.RootCAs = pool
	}
	return credentials.NewTLS(tc), nil
}

func (c *caller) logger(ctx context.Context) *slog.Logger {
	if c.o.log != nil {
		return c.o.log
	}
	return log.FromContext(ctx)
}
