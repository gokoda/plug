package httpserver

import (
	"log/slog"

	"github.com/gokoda/core/di"
	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/gokoda"
	"github.com/gokoda/core/health"
)

// Controller registers routes. Its exported dependency fields (use cases,
// ports) are injected before Register is called:
//
//	type Controller struct {
//		PayRuns *services.PayRunService
//	}
//
//	func (c *Controller) Register(e *httpserver.Engine) {
//		e.Router().Group("/v1").Post("/payruns", c.create)
//	}
type Controller interface {
	Register(e *Engine)
}

// ModuleOption configures Module.
type ModuleOption func(*moduleOptions)

type moduleOptions struct {
	controllers []any
	opts        []Option
}

// WithControllers adds controllers.
func WithControllers(cs ...Controller) ModuleOption {
	return func(o *moduleOptions) {
		for _, c := range cs {
			o.controllers = append(o.controllers, c)
		}
	}
}

// WithOptions passes options to New, such as WithMiddleware.
func WithOptions(opts ...Option) ModuleOption {
	return func(o *moduleOptions) { o.opts = append(o.opts, opts...) }
}

// Module adds an HTTP server to a gokoda service, configured from
// HTTP_SERVER_ADDR (default ":8080"), HTTP_SERVER_CORS_ORIGINS and the
// other Config fields with the HTTP_SERVER_ prefix. It serves the
// controllers' routes, /livez, and /readyz from the service's health. When
// the service provides a discovery.Registry (add plug/etcd's module), the
// server registers itself under the service's name;
// HTTP_SERVER_ADVERTISE_ADDR overrides the address it registers.
//
//	httpserver.Module(httpserver.WithControllers(&webapi.Controller{}))
func Module(opts ...ModuleOption) gokoda.Module {
	var o moduleOptions
	for _, fn := range opts {
		fn(&o)
	}
	return gokoda.NewModule("http-server", func(b *gokoda.Binder) error {
		var cfg Config
		if err := b.Config("HTTP_SERVER", &cfg); err != nil {
			return err
		}
		b.ProvideWith(o.controllers, func(logger *slog.Logger, h *health.Registry, reg di.Optional[discovery.Registry]) *Engine {
			base := []Option{WithLogger(logger), WithHealth(h), func(e *Engine) { e.service = b.Service() }}
			if r, ok := reg.Get(); ok {
				base = append(base, WithRegistry(r, b.Service()))
			}
			srv := New(cfg, append(base, o.opts...)...)
			for _, c := range o.controllers {
				c.(Controller).Register(srv)
			}
			return srv
		})
		return nil
	})
}
