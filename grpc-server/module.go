package grpcserver

import (
	"log/slog"

	"google.golang.org/grpc"

	"github.com/gokoda/core/di"
	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/gokoda"
	"github.com/gokoda/core/health"
)

// Service is a gRPC service implementation. Its exported dependency fields
// are injected before Register is called:
//
//	type PayrollService struct {
//		payrollv1.UnimplementedPayrollServiceServer // embedded value: not injected
//		PayRuns *services.PayRunService
//	}
//
//	func (s *PayrollService) Register(r grpc.ServiceRegistrar) {
//		payrollv1.RegisterPayrollServiceServer(r, s)
//	}
type Service interface {
	Register(r grpc.ServiceRegistrar)
}

// ModuleOption configures Module.
type ModuleOption func(*moduleOptions)

type moduleOptions struct {
	services []any
	opts     []Option
}

// WithServices adds service implementations.
func WithServices(ss ...Service) ModuleOption {
	return func(o *moduleOptions) {
		for _, s := range ss {
			o.services = append(o.services, s)
		}
	}
}

// WithOptions passes options to New, such as WithAuth.
func WithOptions(opts ...Option) ModuleOption {
	return func(o *moduleOptions) { o.opts = append(o.opts, opts...) }
}

// Module adds a gRPC server to a gokoda service, configured from
// GRPC_SERVER_ADDR (default ":9090"), GRPC_SERVER_REFLECTION and the other
// Config fields with the GRPC_SERVER_ prefix. It serves grpc.health.v1
// from the service's health. When the service provides a
// discovery.Registry (add plug/etcd's module), the server registers itself
// under the service's name; GRPC_SERVER_ADVERTISE_ADDR overrides the
// address it registers.
//
//	grpcserver.Module(grpcserver.WithServices(&grpcapi.PayrollService{}))
func Module(opts ...ModuleOption) gokoda.Module {
	var o moduleOptions
	for _, fn := range opts {
		fn(&o)
	}
	return gokoda.NewModule("grpc-server", func(b *gokoda.Binder) error {
		var cfg Config
		if err := b.Config("GRPC_SERVER", &cfg); err != nil {
			return err
		}
		b.ProvideWith(o.services, func(logger *slog.Logger, h *health.Registry, reg di.Optional[discovery.Registry]) *Server {
			base := []Option{WithLogger(logger), WithHealth(h)}
			if r, ok := reg.Get(); ok {
				base = append(base, WithRegistry(r, b.Service()))
			}
			srv := New(cfg, append(base, o.opts...)...)
			srv.Register(func(s *grpc.Server) {
				for _, svc := range o.services {
					svc.(Service).Register(s)
				}
			})
			return srv
		})
		return nil
	})
}
