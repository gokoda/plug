package pg

import (
	"context"
	"io/fs"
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

// WithMigrations applies the goose migrations in fsys when the database
// starts (see MigrateOnStart).
func WithMigrations(fsys fs.FS, opts ...MigrateOption) ModuleOption {
	return func(o *moduleOptions) { o.opts = append(o.opts, MigrateOnStart(fsys, opts...)) }
}

// WithOptions passes options to Open.
func WithOptions(opts ...Option) ModuleOption {
	return func(o *moduleOptions) { o.opts = append(o.opts, opts...) }
}

// Named makes the module provide a second database: its settings come from
// <NAME>_POSTGRES_* and fields receive it with `inject:"name"`.
func Named(name string) ModuleOption { return func(o *moduleOptions) { o.name = name } }

// Module provides a *DB to a gokoda service, configured from POSTGRES_URL,
// POSTGRES_SCHEMA, POSTGRES_MAX_CONNS and the other Config fields with the
// POSTGRES_ prefix. The application name defaults to the service's.
//
//	gokoda.New("payroll").Modules(pg.Module(pg.WithMigrations(migrations.FS)))
func Module(opts ...ModuleOption) gokoda.Module {
	var o moduleOptions
	for _, fn := range opts {
		fn(&o)
	}
	prefix, component, regOpts := "POSTGRES", "postgres", []di.Option(nil)
	if o.name != "" {
		prefix = strings.ToUpper(o.name) + "_POSTGRES"
		component = o.name + "-postgres"
		regOpts = append(regOpts, di.Named(o.name))
	}
	return gokoda.NewModule(component, func(b *gokoda.Binder) error {
		var cfg Config
		if err := b.Config(prefix, &cfg); err != nil {
			return err
		}
		if cfg.AppName == "" {
			cfg.AppName = b.Service()
		}
		b.Provide(func(ctx context.Context, logger *slog.Logger) (*DB, error) {
			return Open(ctx, cfg, append([]Option{WithLogger(logger), WithName(component)}, o.opts...)...)
		}, regOpts...)
		return nil
	})
}
