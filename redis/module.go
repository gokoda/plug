package redis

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

// Named makes the module provide a second Redis: its settings come from
// <NAME>_REDIS_* and fields receive it with `inject:"name"`.
func Named(name string) ModuleOption { return func(o *moduleOptions) { o.name = name } }

// Module provides a *Client (and so a Store) to a gokoda service,
// configured from REDIS_ADDRS, REDIS_PASSWORD, REDIS_KEY_PREFIX and the
// other Config fields with the REDIS_ prefix.
//
//	gokoda.New("payroll").Modules(redis.Module())
func Module(opts ...ModuleOption) gokoda.Module {
	var o moduleOptions
	for _, fn := range opts {
		fn(&o)
	}
	prefix, component, regOpts := "REDIS", "redis", []di.Option(nil)
	if o.name != "" {
		prefix, component = strings.ToUpper(o.name)+"_REDIS", o.name+"-redis"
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
