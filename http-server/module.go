package httpserver

import (
	"log/slog"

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
//	func (c *Controller) Register(s *httpserver.Server) {
//		s.HandleFunc("POST /payruns", c.create)
//	}
type Controller interface {
	Register(s *Server)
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
// controllers' routes, /livez, and /readyz from the service's health.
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
		b.ProvideWith(o.controllers, func(logger *slog.Logger, h *health.Registry) *Server {
			srv := New(cfg, append([]Option{WithLogger(logger), WithHealth(h)}, o.opts...)...)
			for _, c := range o.controllers {
				c.(Controller).Register(srv)
			}
			return srv
		})
		return nil
	})
}
