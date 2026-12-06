// Package pg connects a service to Postgres: a pgx connection pool that
// plugs into app.App, transactions carried in the context, goose migrations
// from an embed.FS, advisory locks, and driver errors mapped to errs kinds.
//
//	db, err := pg.Open(ctx, cfg.Postgres)
//	a.Add(db)
//
//	err = db.Tx(ctx, func(ctx context.Context) error {
//		_, err := db.Exec(ctx, `UPDATE payruns SET status = $1 WHERE id = $2`, "approved", id)
//		return err
//	})
//
// Every query method runs inside the transaction carried by ctx, if there is
// one, so repositories don't need a separate transactional API. Open does no
// network I/O; the pool connects on first use, and Start (called by app.App)
// checks the connection with retries so a service fails fast when Postgres
// is unreachable. Each query gets an OpenTelemetry span, a no-op until
// github.com/gokoda/plug/telemetry installs a provider.
package pg

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/log"
	"github.com/gokoda/core/retry"
)

// Config holds the connection settings. Load it with github.com/gokoda/core/config;
// zero fields get the defaults shown in the tags, so a hand-built Config
// works too.
type Config struct {
	// URL is a postgres:// connection URL or a key=value DSN. When empty,
	// the standard PGHOST, PGUSER, PGPASSWORD, PGDATABASE … variables apply.
	URL string `env:"URL" secret:"true"`
	// Schema becomes the search_path, and Migrate creates it if missing.
	Schema           string        `env:"SCHEMA"`
	MaxConns         int32         `env:"MAX_CONNS" default:"10"`
	MinConns         int32         `env:"MIN_CONNS" default:"0"`
	MaxConnLifetime  time.Duration `env:"MAX_CONN_LIFETIME" default:"1h"`
	MaxConnIdleTime  time.Duration `env:"MAX_CONN_IDLE_TIME" default:"30m"`
	ConnectTimeout   time.Duration `env:"CONNECT_TIMEOUT" default:"5s"`
	StatementTimeout time.Duration `env:"STATEMENT_TIMEOUT"` // zero keeps the server default
	AppName          string        `env:"APP_NAME"`          // shown in pg_stat_activity
	// SimpleProtocol disables prepared statements, as PgBouncer in
	// transaction pooling mode requires.
	SimpleProtocol bool `env:"SIMPLE_PROTOCOL"`
}

func (c Config) withDefaults() Config {
	if c.MaxConns <= 0 {
		c.MaxConns = 10
	}
	if c.MinConns < 0 {
		c.MinConns = 0
	}
	if c.MaxConnLifetime <= 0 {
		c.MaxConnLifetime = time.Hour
	}
	if c.MaxConnIdleTime <= 0 {
		c.MaxConnIdleTime = 30 * time.Minute
	}
	if c.ConnectTimeout <= 0 {
		c.ConnectTimeout = 5 * time.Second
	}
	return c
}

// poolConfig turns a Config into a pgxpool configuration.
func poolConfig(cfg Config) (*pgxpool.Config, error) {
	pc, err := pgxpool.ParseConfig(cfg.URL)
	if err != nil {
		return nil, errs.Wrap(err, errs.KindInvalid, "invalid postgres connection settings")
	}
	pc.MaxConns = cfg.MaxConns
	pc.MinConns = min(cfg.MinConns, cfg.MaxConns)
	pc.MaxConnLifetime = cfg.MaxConnLifetime
	pc.MaxConnIdleTime = cfg.MaxConnIdleTime
	pc.ConnConfig.ConnectTimeout = cfg.ConnectTimeout
	params := pc.ConnConfig.RuntimeParams
	if cfg.Schema != "" {
		params["search_path"] = cfg.Schema
	}
	if cfg.StatementTimeout > 0 {
		params["statement_timeout"] = strconv.FormatInt(cfg.StatementTimeout.Milliseconds(), 10)
	}
	if cfg.AppName != "" {
		params["application_name"] = cfg.AppName
	}
	if cfg.SimpleProtocol {
		pc.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	}
	pc.ConnConfig.Tracer = queryTracer{} // WithPoolConfig can replace it
	return pc, nil
}

// Option configures Open.
type Option func(*options)

type options struct {
	log        *slog.Logger
	name       string
	poolHook   func(*pgxpool.Config)
	migrations fs.FS
	migrateOps []MigrateOption
}

// WithLogger sets the logger (default: log.FromContext of Open's context).
func WithLogger(l *slog.Logger) Option { return func(o *options) { o.log = l } }

// WithName sets the component and health-check name (default "postgres").
// Use it when a service talks to more than one database.
func WithName(name string) Option { return func(o *options) { o.name = name } }

// WithPoolConfig lets you adjust the pgx pool configuration before the pool
// is created: register custom types in AfterConnect, add a query tracer, and
// so on.
func WithPoolConfig(fn func(*pgxpool.Config)) Option { return func(o *options) { o.poolHook = fn } }

// MigrateOnStart makes Start apply the migrations in fsys (see Migrate)
// once Postgres answers, so everything that starts after the database sees
// the current schema.
func MigrateOnStart(fsys fs.FS, opts ...MigrateOption) Option {
	return func(o *options) { o.migrations, o.migrateOps = fsys, opts }
}

// DB is a Postgres connection pool. It is an app.Component and a
// health.Checker, and safe for concurrent use.
type DB struct {
	pool       *pgxpool.Pool
	cfg        Config
	log        *slog.Logger
	name       string
	migrations fs.FS
	migrateOps []MigrateOption
}

// Open builds a pool from cfg. It validates the settings but does not
// connect: connections are made on first use, and Start checks
// connectivity. ctx supplies the default logger.
func Open(ctx context.Context, cfg Config, opts ...Option) (*DB, error) {
	o := options{name: "postgres"}
	for _, fn := range opts {
		fn(&o)
	}
	if o.log == nil {
		o.log = log.FromContext(ctx)
	}
	cfg = cfg.withDefaults()
	pc, err := poolConfig(cfg)
	if err != nil {
		return nil, err
	}
	if o.poolHook != nil {
		o.poolHook(pc)
	}
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, errs.Wrap(err, errs.KindInvalid, "cannot create postgres pool")
	}
	return &DB{pool: pool, cfg: cfg, log: o.log.With("component", o.name), name: o.name, migrations: o.migrations, migrateOps: o.migrateOps}, nil
}

// Pool returns the underlying pgx pool, for anything this package doesn't
// cover. Queries made on it directly do not join context transactions.
func (db *DB) Pool() *pgxpool.Pool { return db.pool }

// Name returns the component name.
func (db *DB) Name() string { return db.name }

// Start checks that Postgres is reachable, retrying a few times with
// backoff so a service starting alongside its database doesn't fail at once.
func (db *DB) Start(ctx context.Context) error {
	err := retry.Do(ctx, db.ping,
		retry.Attempts(5),
		retry.WithBackoff(retry.Backoff{Initial: 500 * time.Millisecond, Max: 5 * time.Second}))
	if err != nil {
		return err
	}
	cc := db.pool.Config().ConnConfig
	db.log.Info("connected to postgres", "host", cc.Host, "database", cc.Database, "schema", db.cfg.Schema)
	if db.migrations != nil {
		if err := Migrate(ctx, db, db.migrations, db.migrateOps...); err != nil {
			return err
		}
	}
	return nil
}

// ping checks connectivity once, bounded by the connect timeout. A timeout
// of this single attempt is reported as unavailable (so Start retries),
// unlike the caller's own context ending.
func (db *DB) ping(ctx context.Context) error {
	pctx, cancel := context.WithTimeout(ctx, db.cfg.ConnectTimeout)
	defer cancel()
	err := db.pool.Ping(pctx)
	if err == nil {
		return nil
	}
	if ctx.Err() == nil && pctx.Err() != nil {
		return errs.Wrap(err, errs.KindUnavailable, "postgres did not answer within %s", db.cfg.ConnectTimeout)
	}
	if mapped := Error(err); errs.KindOf(mapped) != errs.KindUnknown || isContextErr(mapped) {
		return mapped
	}
	return errs.Wrap(err, errs.KindUnavailable, "postgres is unavailable")
}

// Stop closes the pool, waiting for borrowed connections to be returned,
// up to ctx's deadline.
func (db *DB) Stop(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		db.pool.Close()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("postgres pool did not close in time: %w", ctx.Err())
	}
}

// Check pings the database; it makes DB a health.Checker.
func (db *DB) Check(ctx context.Context) error { return db.ping(ctx) }

// querier is what pgxpool.Pool and pgx.Tx have in common.
type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// q returns the transaction in ctx, if it belongs to this DB, or the pool.
func (db *DB) q(ctx context.Context) querier {
	if tx := db.txFrom(ctx); tx != nil {
		return tx
	}
	return db.pool
}

// Exec runs a statement that returns no rows. Errors are mapped with Error.
func (db *DB) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tag, err := db.q(ctx).Exec(ctx, sql, args...)
	return tag, Error(err)
}

// Query runs a query that returns rows. Errors, including those from
// rows.Err, are mapped with Error. Always close the rows.
func (db *DB) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	rows, err := db.q(ctx).Query(ctx, sql, args...)
	if err != nil {
		return nil, Error(err)
	}
	return mappedRows{rows}, nil
}

// QueryRow runs a query expected to return at most one row. Scan returns an
// errs.KindNotFound error when there is none.
func (db *DB) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return mappedRow{db.q(ctx).QueryRow(ctx, sql, args...)}
}

type mappedRow struct{ pgx.Row }

func (r mappedRow) Scan(dest ...any) error { return Error(r.Row.Scan(dest...)) }

type mappedRows struct{ pgx.Rows }

func (r mappedRows) Err() error { return Error(r.Rows.Err()) }
