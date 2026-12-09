package etcd

import (
	"context"
	"log/slog"

	"github.com/gokoda/core/di"
	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/gokoda"
)

// Module adds etcd to a gokoda service: a *Client configured from
// ETCD_ENDPOINTS and the other Config fields with the ETCD_ prefix, which
// is also the service's discovery.Registry and discovery.Resolver. The gRPC
// and HTTP servers then register themselves, and clients can use
// discovery targets.
//
//	etcd.Module() // ETCD_ENDPOINTS=etcd:2379
func Module() gokoda.Module {
	return gokoda.NewModule("etcd", func(b *gokoda.Binder) error {
		var cfg Config
		if err := b.Config("ETCD", &cfg); err != nil {
			return err
		}
		b.Provide(func(ctx context.Context, logger *slog.Logger) (*Client, error) {
			return Open(ctx, cfg, WithLogger(logger))
		}, di.As[discovery.Registry](), di.As[discovery.Resolver]())
		return nil
	})
}
