// Package grpcserver runs gRPC services as an app.Component, with
// interceptors for request IDs, logging, panic recovery, errs → status
// codes and a pluggable auth hook, plus the standard gRPC health service fed
// by the app's health registry.
//
//	srv := grpcserver.New(cfg.GRPC, grpcserver.WithHealth(a.Health()))
//	srv.Register(func(s *grpc.Server) { payrunpb.RegisterPayRunServiceServer(s, handler) })
//	a.Add(srv)
//
// Handlers return errs errors: the kind picks the status code
// (errs.NotFound → codes.NotFound, errs.Precondition → FailedPrecondition …),
// the safe message becomes the status message, and the errs code and
// details travel in a google.rpc.ErrorInfo detail, which the gokoda gRPC
// client turns back into the same errs error. Errors without a kind are
// logged and returned as Internal "internal error". A status error returned
// by a handler passes through unchanged.
//
// Reflection is off unless Config.Reflection is set.
//
// With WithRegistry (in a gokoda service: whenever the service provides a
// discovery.Registry, such as plug/etcd's), the server registers its
// address under the service's name once it is listening and deregisters
// first thing on Stop, so clients using discovery:/// targets find it.
package grpcserver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/health"
	"github.com/gokoda/core/log"
)

// Config holds the server settings. Load it with github.com/gokoda/core/config;
// zero fields get the defaults shown in the tags.
type Config struct {
	Addr              string        `env:"ADDR" default:":9090"`
	MaxRecvMsgBytes   int           `env:"MAX_RECV_MSG_BYTES" default:"4194304"`
	MaxSendMsgBytes   int           `env:"MAX_SEND_MSG_BYTES" default:"4194304"`
	KeepaliveTime     time.Duration `env:"KEEPALIVE_TIME" default:"20s"`    // ping idle clients this often
	KeepaliveTimeout  time.Duration `env:"KEEPALIVE_TIMEOUT" default:"20s"` // and drop them if no answer
	MaxConnectionIdle time.Duration `env:"MAX_CONNECTION_IDLE" default:"1h"`
	Reflection        bool          `env:"REFLECTION"` // expose the reflection service (for grpcurl)
	TLSCertFile       string        `env:"TLS_CERT_FILE"`
	TLSKeyFile        string        `env:"TLS_KEY_FILE"`
	// AdvertiseAddr is the address registered for discovery ("host:port"
	// or a host, which takes Addr's port). By default it is the listening
	// address, with a wildcard host replaced by this machine's address.
	AdvertiseAddr string `env:"ADVERTISE_ADDR"`
}

func (c Config) withDefaults() Config {
	if c.Addr == "" {
		c.Addr = ":9090"
	}
	if c.MaxRecvMsgBytes <= 0 {
		c.MaxRecvMsgBytes = 4 << 20
	}
	if c.MaxSendMsgBytes <= 0 {
		c.MaxSendMsgBytes = 4 << 20
	}
	if c.KeepaliveTime <= 0 {
		c.KeepaliveTime = 20 * time.Second
	}
	if c.KeepaliveTimeout <= 0 {
		c.KeepaliveTimeout = 20 * time.Second
	}
	if c.MaxConnectionIdle <= 0 {
		c.MaxConnectionIdle = time.Hour
	}
	return c
}

// AuthFunc authenticates and authorises a call before it reaches the
// handler. Return a context carrying the principal, or an errs error
// (errs.Unauthenticated, errs.Forbidden). It is not called for the health
// and reflection services.
type AuthFunc func(ctx context.Context, fullMethod string) (context.Context, error)

// Option configures a Server.
type Option func(*Server)

// WithLogger sets the logger (default: the app's logger from the start context).
func WithLogger(l *slog.Logger) Option { return func(s *Server) { s.log = l } }

// WithName sets the component name (default "grpc").
func WithName(name string) Option { return func(s *Server) { s.name = name } }

// WithHealth serves the registry through the standard gRPC health service.
// Pass app.Health() so health follows the app and its components. Without
// it, the health service reports SERVING while the server runs.
func WithHealth(r *health.Registry) Option { return func(s *Server) { s.health = r } }

// WithAuth runs fn before every handler.
func WithAuth(fn AuthFunc) Option { return func(s *Server) { s.auth = fn } }

// WithUnaryInterceptors adds interceptors that run after the built-in ones
// and the auth hook, closest to the handler.
func WithUnaryInterceptors(in ...grpc.UnaryServerInterceptor) Option {
	return func(s *Server) { s.unary = append(s.unary, in...) }
}

// WithStreamInterceptors adds stream interceptors that run after the
// built-in ones and the auth hook.
func WithStreamInterceptors(in ...grpc.StreamServerInterceptor) Option {
	return func(s *Server) { s.stream = append(s.stream, in...) }
}

// WithServerOptions adds raw grpc.ServerOptions, applied after the ones
// built from Config.
func WithServerOptions(opts ...grpc.ServerOption) Option {
	return func(s *Server) { s.extra = append(s.extra, opts...) }
}

// WithRegistry registers the server in r as service, protocol
// discovery.ProtocolGRPC, while it runs (see the package documentation).
func WithRegistry(r discovery.Registry, service string) Option {
	return func(s *Server) { s.registry, s.service = r, service }
}

// Server is a gRPC server. Register services before Start.
type Server struct {
	cfg    Config
	name   string
	log    *slog.Logger
	health *health.Registry
	auth   AuthFunc
	unary  []grpc.UnaryServerInterceptor
	stream []grpc.StreamServerInterceptor
	extra  []grpc.ServerOption

	registry   discovery.Registry
	service    string
	registered *discovery.Endpoint // set by Start when registered

	grpc     *grpc.Server
	listener net.Listener
	addr     atomic.Pointer[string] // the bound address, set by Start
	done     chan struct{}
}

// New returns a server for cfg. It panics if the TLS files can't be
// loaded: configuration errors should stop the service at start-up.
func New(cfg Config, opts ...Option) *Server {
	s := &Server{cfg: cfg.withDefaults(), name: "grpc"}
	for _, o := range opts {
		o(s)
	}
	sopts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(s.cfg.MaxRecvMsgBytes),
		grpc.MaxSendMsgSize(s.cfg.MaxSendMsgBytes),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle: s.cfg.MaxConnectionIdle,
			Time:              s.cfg.KeepaliveTime,
			Timeout:           s.cfg.KeepaliveTimeout,
		}),
		grpc.ChainUnaryInterceptor(append(s.builtinUnary(), s.unary...)...),
		grpc.ChainStreamInterceptor(append(s.builtinStream(), s.stream...)...),
	}
	if s.cfg.TLSCertFile != "" && s.cfg.TLSKeyFile != "" {
		creds, err := credentials.NewServerTLSFromFile(s.cfg.TLSCertFile, s.cfg.TLSKeyFile)
		if err != nil {
			panic(fmt.Sprintf("grpcserver: load TLS key pair: %v", err))
		}
		sopts = append(sopts, grpc.Creds(creds))
	}
	s.grpc = grpc.NewServer(append(sopts, s.extra...)...)
	healthpb.RegisterHealthServer(s.grpc, &healthServer{reg: s.health})
	if s.cfg.Reflection {
		reflection.Register(s.grpc)
	}
	return s
}

// Register calls fn with the underlying *grpc.Server, to register
// generated services:
//
//	srv.Register(func(s *grpc.Server) { pb.RegisterLedgerServer(s, impl) })
func (s *Server) Register(fn func(s *grpc.Server)) { fn(s.grpc) }

// Name returns the component name.
func (s *Server) Name() string { return s.name }

// Addr returns the address the server listens on, after Start; useful with
// Addr ":0" in tests.
func (s *Server) Addr() string {
	if a := s.addr.Load(); a != nil {
		return *a
	}
	return ""
}

// Start listens and serves in the background. A listen error fails Start; a
// later serve error shuts the app down via app.Fail.
func (s *Server) Start(ctx context.Context) error {
	if s.log == nil {
		s.log = log.FromContext(ctx)
	}
	s.log = s.log.With("component", s.name)
	ln, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", s.cfg.Addr, err)
	}
	s.listener = ln
	bound := ln.Addr().String()
	s.addr.Store(&bound)
	s.done = make(chan struct{})
	go func() {
		defer close(s.done)
		if err := s.grpc.Serve(ln); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			app.Fail(ctx, fmt.Errorf("grpc server: %w", err))
		}
	}()
	s.log.Info("grpc server listening", "addr", ln.Addr().String(), "reflection", s.cfg.Reflection)
	if err := s.register(ctx, bound); err != nil {
		s.grpc.Stop()
		<-s.done
		return err
	}
	return nil
}

// register announces the server in the registry, if it has one.
func (s *Server) register(ctx context.Context, bound string) error {
	if s.registry == nil {
		return nil
	}
	addr, err := discovery.AdvertiseAddr(s.cfg.AdvertiseAddr, bound)
	if err != nil {
		return err
	}
	e := discovery.Endpoint{Service: s.service, Protocol: discovery.ProtocolGRPC, ID: discovery.InstanceID(), Addr: addr}
	if err := s.registry.Register(ctx, e); err != nil {
		return fmt.Errorf("register %s for discovery: %w", s.service, err)
	}
	s.registered = &e
	return nil
}

// Stop deregisters the server from discovery, stops accepting calls and waits for running ones to finish, up to
// ctx's deadline; then it cancels the rest.
func (s *Server) Stop(ctx context.Context) error {
	if s.done == nil {
		return nil
	}
	if e := s.registered; e != nil { // first, so clients stop picking this server
		if err := s.registry.Deregister(ctx, *e); err != nil {
			s.log.Warn("could not deregister from discovery", "err", err)
		}
		s.registered = nil
	}
	stopped := make(chan struct{})
	go func() {
		s.grpc.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
		<-s.done
		return nil
	case <-ctx.Done():
		s.grpc.Stop()
		<-s.done
		return fmt.Errorf("grpc server did not drain in time: %w", ctx.Err())
	}
}
