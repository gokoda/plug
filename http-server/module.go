package httpserver

import (
	"log/slog"
	"strings"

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
	prefix      string
}

// defaultPrefix is where Module reads its settings unless WithConfigPrefix
// says otherwise.
const defaultPrefix = "HTTP_SERVER"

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

// WithConfigPrefix reads the engine's settings with another prefix
// (default HTTP_SERVER), so a service can run a second engine, such as an
// internal admin API next to the public one:
//
//	httpserver.Module(httpserver.WithControllers(&webapi.Controller{})),
//	httpserver.Module(httpserver.WithConfigPrefix("ADMIN_HTTP"), httpserver.WithControllers(&adminapi.Controller{})),
//
// ADMIN_HTTP_ADDR=:9091 and the other settings then configure the second
// one. Its component is named after the prefix ("admin-http"), it is
// provided as a named value (inject it with `inject:"ADMIN_HTTP"`), and it
// isn't registered for discovery: only the default engine is.
func WithConfigPrefix(prefix string) ModuleOption {
	return func(o *moduleOptions) { o.prefix = prefix }
}

// Module adds an HTTP server to a gokoda service, configured from
// HTTP_SERVER_ADDR (default ":8080"), HTTP_SERVER_CORS_ORIGINS and the
// other Config fields with the HTTP_SERVER_ prefix (see WithConfigPrefix).
// It builds the OpenAPI document from the controllers' routes, titled
// with the service's name, unless HTTP_SERVER_API_GENERATION_ENABLED=false. It serves the
// controllers' routes, /livez, and /readyz from the service's health. When
// the service provides a discovery.Registry (add plug/etcd's module), the
// server registers itself under the service's name;
// HTTP_SERVER_ADVERTISE_ADDR overrides the address it registers.
//
//	httpserver.Module(httpserver.WithControllers(&webapi.Controller{}))
func Module(opts ...ModuleOption) gokoda.Module {
	o := moduleOptions{prefix: defaultPrefix}
	for _, fn := range opts {
		fn(&o)
	}
	primary := o.prefix == defaultPrefix
	name, component := "http-server", "http"
	var provide []di.Option
	if !primary {
		name = strings.ToLower(strings.ReplaceAll(o.prefix, "_", "-"))
		component = name
		provide = append(provide, di.Named(o.prefix))
	}
	return gokoda.NewModule(name, func(b *gokoda.Binder) error {
		var cfg Config
		if err := b.Config(o.prefix, &cfg); err != nil {
			return err
		}
		b.ProvideWith(o.controllers, func(logger *slog.Logger, h *health.Registry, reg di.Optional[discovery.Registry]) *Engine {
			base := []Option{WithLogger(logger), WithHealth(h), WithName(component), func(e *Engine) { e.service = b.Service() }}
			if r, ok := reg.Get(); ok && primary {
				base = append(base, WithRegistry(r, b.Service()))
			}
			srv := New(cfg, append(base, o.opts...)...)
			for _, c := range o.controllers {
				c.(Controller).Register(srv)
			}
			return srv
		}, provide...)
		return nil
	})
}
