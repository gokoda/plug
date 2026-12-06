package es

import (
	"context"
	"log/slog"
	"strings"

	"github.com/gokoda/core/di"
	"github.com/gokoda/core/gokoda"
)

// ModuleOption configures Module.
type ModuleOption func(*moduleOptions)

type moduleOptions struct {
	name string
	opts []Option
}

// WithOptions passes options to Open.
func WithOptions(opts ...Option) ModuleOption {
	return func(o *moduleOptions) { o.opts = append(o.opts, opts...) }
}

// Named makes the module provide a second cluster: its settings come from
// <NAME>_ES_* and fields receive it with `inject:"name"`.
func Named(name string) ModuleOption { return func(o *moduleOptions) { o.name = name } }

// Module provides a *Client to a gokoda service, configured from
// ES_ADDRESSES, ES_USERNAME, ES_PASSWORD, ES_API_KEY and the other Config
// fields with the ES_ prefix.
//
//	gokoda.New("payroll").Modules(es.Module())
func Module(opts ...ModuleOption) gokoda.Module {
	var o moduleOptions
	for _, fn := range opts {
		fn(&o)
	}
	prefix, component, regOpts := "ES", "elasticsearch", []di.Option(nil)
	if o.name != "" {
		prefix, component = strings.ToUpper(o.name)+"_ES", o.name+"-elasticsearch"
		regOpts = append(regOpts, di.Named(o.name))
	}
	return gokoda.NewModule(component, func(b *gokoda.Binder) error {
		var cfg Config
		if err := b.Config(prefix, &cfg); err != nil {
			return err
		}
		b.Provide(func(ctx context.Context, logger *slog.Logger) (*Client, error) {
			return Open(ctx, cfg, append([]Option{WithLogger(logger), WithName(component)}, o.opts...)...)
		}, regOpts...)
		return nil
	})
}
