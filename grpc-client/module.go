package grpcclient

import (
	"context"
	"log/slog"
	"strings"

	"google.golang.org/grpc"

	"github.com/gokoda/core/di"
	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/gokoda"
)

// Module adds a client for another service to a gokoda service. name
// picks the settings, <NAME>_GRPC_TARGET, <NAME>_GRPC_TIMEOUT and the other
// Config fields with the <NAME>_GRPC_ prefix, and newClient is the
// generated constructor. Fields of the client's type are injected:
//
//	grpcclient.Module("PAYROLL", payrollv1.NewPayrollServiceClient) // PAYROLL_GRPC_TARGET=payroll:9090
//
//	type Projector struct {
//		Payroll payrollv1.PayrollServiceClient
//	}
//
// The connection starts and stops with the service; calls carry the
// service's name as the caller. When the service provides a
// discovery.Resolver (add plug/etcd's module), targets such as
// discovery:///payroll reach the endpoints payroll registered.
func Module[C any](name string, newClient func(grpc.ClientConnInterface) C, opts ...Option) gokoda.Module {
	prefix := strings.ToUpper(name) + "_GRPC"
	component := strings.ToLower(name) + "-grpc"
	return gokoda.NewModule(component, func(b *gokoda.Binder) error {
		var cfg Config
		if err := b.Config(prefix, &cfg); err != nil {
			return err
		}
		b.Provide(func(ctx context.Context, logger *slog.Logger, res di.Optional[discovery.Resolver]) (*moduleClient[C], error) {
			base := []Option{WithLogger(logger), WithName(component), WithCaller(b.Service())}
			if r, ok := res.Get(); ok {
				base = append(base, WithResolver(r))
			}
			conn, err := Dial(ctx, cfg, append(base, opts...)...)
			if err != nil {
				return nil, err
			}
			return &moduleClient[C]{Conn: conn, client: newClient(conn)}, nil
		})
		b.Provide(func(m *moduleClient[C]) C { return m.client })
		return nil
	})
}

// moduleClient keeps one module's connection, so it starts and stops with
// the service, and its typed client.
type moduleClient[C any] struct {
	*Conn
	client C
}
