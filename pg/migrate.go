package pg

import (
	"context"
	"errors"
	"fmt"
	"io/fs"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

// MigrateOption configures Migrate.
type MigrateOption func(*migrateOptions)

type migrateOptions struct {
	dir string
}

// Dir sets the directory inside fsys that holds the migrations. By default
// Migrate uses "migrations" if fsys has such a directory, and the root of
// fsys otherwise, so both of these work:
//
//	//go:embed migrations/*.sql
//	var migrations embed.FS
//
//	//go:embed *.sql
//	var migrations embed.FS
func Dir(dir string) MigrateOption { return func(o *migrateOptions) { o.dir = dir } }

// Migrate applies the pending goose SQL migrations in fsys, in version
// order (files named like 00001_create_payruns.sql). It creates the
// configured schema first if it is missing, and holds a Postgres advisory
// lock while it runs, so replicas starting together migrate one at a time.
func Migrate(ctx context.Context, db *DB, fsys fs.FS, opts ...MigrateOption) error {
	var o migrateOptions
	for _, fn := range opts {
		fn(&o)
	}
	sub, dir, err := migrationsFS(fsys, o.dir)
	if err != nil {
		return err
	}

	if db.cfg.Schema != "" {
		if _, err := db.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{db.cfg.Schema}.Sanitize()); err != nil {
			return fmt.Errorf("pg: create schema %s: %w", db.cfg.Schema, err)
		}
	}

	provider, closeDB, err := newProvider(db, sub, dir)
	if err != nil {
		return err
	}
	defer closeDB()
	results, err := provider.Up(ctx)
	for _, r := range results {
		if r.Error == nil {
			db.log.Info("applied migration", "version", r.Source.Version, "file", r.Source.Path, "took", r.Duration)
		}
	}
	if err != nil {
		return fmt.Errorf("pg: migrate: %w", Error(err))
	}
	return nil
}

// migrationsFS returns the directory of fsys that holds the migrations:
// dir if given, else "migrations" if it exists, else the root.
func migrationsFS(fsys fs.FS, dir string) (fs.FS, string, error) {
	if dir == "" {
		dir = "."
		if fi, err := fs.Stat(fsys, "migrations"); err == nil && fi.IsDir() {
			dir = "migrations"
		}
	}
	if fi, err := fs.Stat(fsys, dir); err != nil || !fi.IsDir() {
		return nil, dir, fmt.Errorf("pg: migrations directory %q not found", dir)
	}
	sub, err := fs.Sub(fsys, dir)
	if err != nil {
		return nil, dir, fmt.Errorf("pg: migrations directory %q: %w", dir, err)
	}
	return sub, dir, nil
}

// MigrateDown rolls back the last steps applied migrations, newest first,
// using each file's "-- +goose Down" section. It takes the same options and
// lock as Migrate.
func MigrateDown(ctx context.Context, db *DB, fsys fs.FS, steps int, opts ...MigrateOption) error {
	var o migrateOptions
	for _, fn := range opts {
		fn(&o)
	}
	sub, dir, err := migrationsFS(fsys, o.dir)
	if err != nil {
		return err
	}
	provider, closeDB, err := newProvider(db, sub, dir)
	if err != nil {
		return err
	}
	defer closeDB()
	for range steps {
		r, err := provider.Down(ctx)
		if errors.Is(err, goose.ErrNoNextVersion) {
			return nil // nothing left to roll back
		}
		if err != nil {
			return fmt.Errorf("pg: migrate down: %w", Error(err))
		}
		db.log.Info("rolled back migration", "version", r.Source.Version, "file", r.Source.Path, "took", r.Duration)
	}
	return nil
}

// MigrationVersion returns the newest applied migration version (0 if none).
func MigrationVersion(ctx context.Context, db *DB, fsys fs.FS, opts ...MigrateOption) (int64, error) {
	var o migrateOptions
	for _, fn := range opts {
		fn(&o)
	}
	sub, dir, err := migrationsFS(fsys, o.dir)
	if err != nil {
		return 0, err
	}
	provider, closeDB, err := newProvider(db, sub, dir)
	if err != nil {
		return 0, err
	}
	defer closeDB()
	return provider.GetDBVersion(ctx)
}

func newProvider(db *DB, sub fs.FS, dir string) (*goose.Provider, func(), error) {
	sqlDB := stdlib.OpenDBFromPool(db.pool) // closing it leaves the pool open
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		sqlDB.Close()
		return nil, nil, fmt.Errorf("pg: migration lock: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, sqlDB, sub, goose.WithSessionLocker(locker))
	if errors.Is(err, goose.ErrNoMigrations) {
		sqlDB.Close()
		return nil, nil, fmt.Errorf("pg: no migrations found in %q", dir)
	}
	if err != nil {
		sqlDB.Close()
		return nil, nil, fmt.Errorf("pg: migrations: %w", err)
	}
	return provider, func() { _ = sqlDB.Close() }, nil
}
