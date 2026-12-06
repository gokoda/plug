//go:build integration

package pg

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/gokoda/core/errs"
)

//go:embed testdata/migrations/*.sql
var testMigrations embed.FS

// pgURL is the URL of the Postgres container shared by the tests.
var pgURL string

func TestMain(m *testing.M) {
	ctx := context.Background()
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "postgres:17-alpine",
			ExposedPorts: []string{"5432/tcp"},
			Env:          map[string]string{"POSTGRES_USER": "gk", "POSTGRES_PASSWORD": "gk", "POSTGRES_DB": "gk"},
			WaitingFor: wait.ForAll(
				wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
				wait.ForListeningPort("5432/tcp"),
			).WithDeadline(time.Minute),
		},
		Started: true,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "start postgres container:", err)
		os.Exit(1)
	}
	host, _ := c.Host(ctx)
	port, _ := c.MappedPort(ctx, "5432/tcp")
	pgURL = fmt.Sprintf("postgres://gk:gk@%s:%s/gk?sslmode=disable", host, port.Port())
	code := m.Run()
	_ = c.Terminate(ctx)
	os.Exit(code)
}

var schemaSeq struct {
	sync.Mutex
	n int
}

// migrated opens a DB on a fresh schema with the test migrations applied.
func migrated(t *testing.T, cfg Config) *DB {
	t.Helper()
	schemaSeq.Lock()
	schemaSeq.n++
	cfg.Schema = fmt.Sprintf("t%d", schemaSeq.n)
	schemaSeq.Unlock()
	cfg.URL = pgURL
	ctx := context.Background()
	db, err := Open(ctx, cfg, quiet)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := db.Stop(sctx); err != nil {
			t.Errorf("Stop: %v (a connection was not returned)", err)
		}
	})
	if err := db.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, db, testMigrations, Dir("testdata/migrations")); err != nil {
		t.Fatal(err)
	}
	return db
}

func count(t *testing.T, db *DB, ctx context.Context) int {
	t.Helper()
	var n int
	if err := db.QueryRow(ctx, "SELECT count(*) FROM payruns").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestIntegrationStartCheckStop(t *testing.T) {
	db := migrated(t, Config{})
	if err := db.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestIntegrationMigrateIsIdempotentAndSerialised(t *testing.T) {
	db := migrated(t, Config{})
	ctx := context.Background()
	var wg sync.WaitGroup
	errc := make(chan error, 3)
	for range 3 {
		wg.Go(func() { errc <- Migrate(ctx, db, testMigrations, Dir("testdata/migrations")) })
	}
	wg.Wait()
	close(errc)
	for err := range errc {
		if err != nil {
			t.Fatal(err)
		}
	}
	var schema string
	if err := db.QueryRow(ctx, "SELECT table_schema FROM information_schema.tables WHERE table_name = 'payruns' AND table_schema = current_schema()").Scan(&schema); err != nil {
		t.Fatalf("payruns not in the configured schema: %v", err)
	}
	if err := Migrate(ctx, db, testMigrations); err == nil {
		t.Error("an FS with no migrations at its root or in migrations/ should fail")
	}
}

func TestIntegrationErrorKinds(t *testing.T) {
	db := migrated(t, Config{})
	ctx := context.Background()
	if _, err := db.Exec(ctx, "INSERT INTO payruns (id, ref, amount) VALUES ('run_1', 'R1', 100)"); err != nil {
		t.Fatal(err)
	}

	_, err := db.Exec(ctx, "INSERT INTO payruns (id, ref, amount) VALUES ('run_2', 'R1', 100)")
	if e, _ := errs.As(err); !errs.Is(err, errs.KindConflict) || e.Details["constraint"] != "payruns_ref_key" {
		t.Errorf("duplicate ref: %v", err)
	}
	_, err = db.Exec(ctx, "INSERT INTO payruns (id, ref, amount) VALUES ('run_3', 'R3', -5)")
	if !errs.Is(err, errs.KindInvalid) {
		t.Errorf("check violation: %v", err)
	}
	_, err = db.Exec(ctx, "INSERT INTO payslips (id, payrun_id) VALUES ('ps_1', 'run_missing')")
	if !errs.Is(err, errs.KindPrecondition) {
		t.Errorf("foreign key: %v", err)
	}
	var status string
	err = db.QueryRow(ctx, "SELECT status FROM payruns WHERE id = $1", "run_missing").Scan(&status)
	if !errs.Is(err, errs.KindNotFound) {
		t.Errorf("no rows: %v", err)
	}
	if _, err := db.Exec(ctx, "SELEC nonsense"); errs.KindOf(err) != errs.KindUnknown {
		t.Errorf("syntax errors should stay unknown: %v", err)
	}

	rows, err := db.Query(ctx, "SELECT id FROM payruns ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	rows.Close()
	if rows.Err() != nil || len(ids) != 1 || ids[0] != "run_1" {
		t.Errorf("rows = %v, err = %v", ids, rows.Err())
	}
}

func TestIntegrationStatementTimeout(t *testing.T) {
	db := migrated(t, Config{StatementTimeout: 50 * time.Millisecond})
	_, err := db.Exec(context.Background(), "SELECT pg_sleep(1)")
	if !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("statement timeout: %v", err)
	}
}

func TestIntegrationTx(t *testing.T) {
	db := migrated(t, Config{})
	ctx := context.Background()
	insert := func(ctx context.Context, id string) error {
		_, err := db.Exec(ctx, "INSERT INTO payruns (id, ref, amount) VALUES ($1, $1, 1)", id)
		return err
	}

	t.Run("commit", func(t *testing.T) {
		err := db.Tx(ctx, func(ctx context.Context) error {
			if !db.InTx(ctx) {
				t.Error("InTx false inside Tx")
			}
			if err := insert(ctx, "c1"); err != nil {
				return err
			}
			if got := count(t, db, context.Background()); got != 0 {
				t.Errorf("uncommitted row visible outside the tx: %d", got)
			}
			return insert(ctx, "c2")
		})
		if err != nil || count(t, db, ctx) != 2 {
			t.Fatalf("err = %v, count = %d", err, count(t, db, ctx))
		}
	})

	t.Run("rollback on error", func(t *testing.T) {
		boom := errors.New("boom")
		err := db.Tx(ctx, func(ctx context.Context) error {
			_ = insert(ctx, "r1")
			return boom
		})
		if err != boom || count(t, db, ctx) != 2 {
			t.Fatalf("err = %v, count = %d", err, count(t, db, ctx))
		}
	})

	t.Run("rollback on panic", func(t *testing.T) {
		func() {
			defer func() {
				if recover() == nil {
					t.Error("panic was swallowed")
				}
			}()
			_ = db.Tx(ctx, func(ctx context.Context) error {
				_ = insert(ctx, "p1")
				panic("bug")
			})
		}()
		if count(t, db, ctx) != 2 {
			t.Fatal("panicking tx was committed")
		}
	})

	t.Run("nested joins outer", func(t *testing.T) {
		err := db.Tx(ctx, func(ctx context.Context) error {
			if err := db.Tx(ctx, func(ctx context.Context) error { return insert(ctx, "n1") }); err != nil {
				return err
			}
			return errors.New("outer fails")
		})
		if err == nil || count(t, db, ctx) != 2 {
			t.Fatalf("inner work should roll back with the outer tx; count = %d", count(t, db, ctx))
		}
	})

	t.Run("read only", func(t *testing.T) {
		err := db.Tx(ctx, func(ctx context.Context) error { return insert(ctx, "ro") }, ReadOnly)
		if err == nil {
			t.Fatal("insert in a read-only tx should fail")
		}
	})

	t.Run("serializable option", func(t *testing.T) {
		err := db.Tx(ctx, func(ctx context.Context) error {
			_, err := db.Exec(ctx, "SET CONSTRAINTS ALL DEFERRED")
			return err
		}, Serializable)
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestIntegrationTryLock(t *testing.T) {
	db := migrated(t, Config{})
	ctx := context.Background()
	release, ok, err := db.TryLock(ctx, "relay")
	if err != nil || !ok {
		t.Fatalf("first TryLock = %v, %v", ok, err)
	}
	_, ok2, err := db.TryLock(ctx, "relay")
	if err != nil || ok2 {
		t.Fatalf("second TryLock = %v, %v; want held elsewhere", ok2, err)
	}
	releaseOther, ok3, _ := db.TryLock(ctx, "other")
	if !ok3 {
		t.Error("a different key should be free")
	}
	releaseOther()
	release()
	release()
	release4, ok4, err := db.TryLock(ctx, "relay")
	if err != nil || !ok4 {
		t.Fatalf("TryLock after release = %v, %v", ok4, err)
	}
	release4()
}

func TestIntegrationTxLockSerialises(t *testing.T) {
	db := migrated(t, Config{})
	ctx := context.Background()
	held := make(chan struct{})
	var order []string
	var mu sync.Mutex
	note := func(s string) { mu.Lock(); order = append(order, s); mu.Unlock() }

	var wg sync.WaitGroup
	wg.Go(func() {
		_ = db.Tx(ctx, func(ctx context.Context) error {
			if err := db.TxLock(ctx, "employee:1"); err != nil {
				return err
			}
			close(held)
			time.Sleep(200 * time.Millisecond)
			note("first done")
			return nil
		})
	})
	<-held
	err := db.Tx(ctx, func(ctx context.Context) error {
		if err := db.TxLock(ctx, "employee:1"); err != nil {
			return err
		}
		note("second got lock")
		return nil
	})
	wg.Wait()
	if err != nil || len(order) != 2 || order[0] != "first done" {
		t.Fatalf("err = %v, order = %v", err, order)
	}
}
