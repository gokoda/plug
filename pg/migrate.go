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

	sqlDB := stdlib.OpenDBFromPool(db.pool) // closing it leaves the pool open
	defer sqlDB.Close()
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return fmt.Errorf("pg: migration lock: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, sqlDB, sub, goose.WithSessionLocker(locker))
	if errors.Is(err, goose.ErrNoMigrations) {
		return fmt.Errorf("pg: no migrations found in %q", dir)
	}
	if err != nil {
		return fmt.Errorf("pg: migrations: %w", err)
	}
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
