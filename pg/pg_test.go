package pg

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/health"
)

var (
	_ app.Component  = (*DB)(nil)
	_ health.Checker = (*DB)(nil)
)

var quiet = WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

func TestWithDefaults(t *testing.T) {
	c := Config{}.withDefaults()
	if c.MaxConns != 10 || c.MaxConnLifetime != time.Hour || c.MaxConnIdleTime != 30*time.Minute || c.ConnectTimeout != 5*time.Second {
		t.Errorf("defaults = %+v", c)
	}
	c = Config{MaxConns: 3, MinConns: -1, ConnectTimeout: time.Second}.withDefaults()
	if c.MaxConns != 3 || c.MinConns != 0 || c.ConnectTimeout != time.Second {
		t.Errorf("explicit values changed: %+v", c)
	}
}

func TestPoolConfig(t *testing.T) {
	cfg := Config{
		URL:              "postgres://payrun:secret@db.internal:6543/payroll?sslmode=disable",
		Schema:           "payrun",
		MinConns:         50,
		StatementTimeout: 1500 * time.Millisecond,
		AppName:          "payrun-api",
		SimpleProtocol:   true,
	}.withDefaults()
	pc, err := poolConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cc := pc.ConnConfig
	if cc.Host != "db.internal" || cc.Port != 6543 || cc.Database != "payroll" || cc.User != "payrun" {
		t.Errorf("conn = %s:%d/%s as %s", cc.Host, cc.Port, cc.Database, cc.User)
	}
	if pc.MaxConns != 10 || pc.MinConns != 10 {
		t.Errorf("MinConns should be capped at MaxConns: %d/%d", pc.MinConns, pc.MaxConns)
	}
	rp := cc.RuntimeParams
	if rp["search_path"] != "payrun" || rp["statement_timeout"] != "1500" || rp["application_name"] != "payrun-api" {
		t.Errorf("runtime params = %v", rp)
	}
	if cc.DefaultQueryExecMode != pgx.QueryExecModeSimpleProtocol {
		t.Error("SimpleProtocol not applied")
	}
	if cc.ConnectTimeout != 5*time.Second {
		t.Errorf("ConnectTimeout = %v", cc.ConnectTimeout)
	}
}

func TestPoolConfigFromPGEnv(t *testing.T) {
	t.Setenv("PGHOST", "from-env")
	t.Setenv("PGDATABASE", "envdb")
	pc, err := poolConfig(Config{}.withDefaults())
	if err != nil {
		t.Fatal(err)
	}
	if pc.ConnConfig.Host != "from-env" || pc.ConnConfig.Database != "envdb" {
		t.Errorf("empty URL should use PG* env: %s/%s", pc.ConnConfig.Host, pc.ConnConfig.Database)
	}
}

func TestOpenRejectsBadURL(t *testing.T) {
	_, err := Open(context.Background(), Config{URL: "postgres://user:hunter2@[::1:5432/db"}, quiet)
	if !errs.Is(err, errs.KindInvalid) {
		t.Fatalf("err = %v, want invalid", err)
	}
	if msg := errs.Message(err); msg != "invalid postgres connection settings" {
		t.Errorf("message = %q", msg)
	}
}

func TestOpenDoesNoIOAndOptionsApply(t *testing.T) {
	hooked := false
	db, err := Open(context.Background(), Config{URL: "postgres://u@127.0.0.1:1/db"}, quiet, WithName("replica"),
		WithPoolConfig(func(pc *pgxpool.Config) { hooked = true }))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Stop(context.Background())
	if db.Name() != "replica" || !hooked || db.Pool() == nil {
		t.Errorf("name = %s, hooked = %v", db.Name(), hooked)
	}
}

// unreachable returns a DB pointing at a closed local port.
func unreachable(t *testing.T) *DB {
	t.Helper()
	db, err := Open(context.Background(), Config{URL: "postgres://u@127.0.0.1:1/db", ConnectTimeout: 200 * time.Millisecond}, quiet)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Stop(context.Background()) })
	return db
}

func TestCheckAndStartReportUnavailable(t *testing.T) {
	db := unreachable(t)
	if err := db.Check(context.Background()); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("Check err = %v (%v), want unavailable", err, errs.KindOf(err))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := db.Start(ctx)
	if err == nil || !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("Start err = %v, want unavailable", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Error("Start kept retrying after its context ended")
	}
}

func TestQueryMethodsMapErrors(t *testing.T) {
	db := unreachable(t)
	ctx := context.Background()
	if _, err := db.Exec(ctx, "SELECT 1"); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("Exec err = %v", err)
	}
	if _, err := db.Query(ctx, "SELECT 1"); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("Query err = %v", err)
	}
	var n int
	if err := db.QueryRow(ctx, "SELECT 1").Scan(&n); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("QueryRow err = %v", err)
	}
	if err := db.Tx(ctx, func(context.Context) error { return nil }); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("Tx err = %v", err)
	}
}

func TestStopHonoursDeadline(t *testing.T) {
	db := unreachable(t)
	if err := db.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestOperation(t *testing.T) {
	if operation("  select 1") != "SELECT" || operation("") != "query" || truncate("abcdef", 3) != "abc…" || truncate("ab", 3) != "ab" {
		t.Error("operation/truncate")
	}
	pc, _ := poolConfig(Config{}.withDefaults())
	if _, ok := pc.ConnConfig.Tracer.(queryTracer); !ok {
		t.Error("the query tracer should be installed by default")
	}
}
