package pg_test

import (
	"context"
	"embed"
	"fmt"
	"os"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/config"
	"github.com/gokoda/plug/pg"
)

//go:embed testdata/migrations/*.sql
var migrations embed.FS

// Load the config, open the pool, migrate and hand the DB to the app.
func Example() {
	os.Setenv("PAYRUN_PG_URL", "postgres://payrun:secret@localhost:5432/payroll")
	defer os.Unsetenv("PAYRUN_PG_URL")

	var cfg struct {
		Postgres pg.Config `env:"PG"`
	}
	config.MustLoad("PAYRUN", &cfg)

	ctx := context.Background()
	db, err := pg.Open(ctx, cfg.Postgres) // no I/O yet
	if err != nil {
		panic(err)
	}
	a := app.New("payrun")
	a.Add(db) // Start checks the connection, Stop closes the pool

	fmt.Println(db.Name(), cfg.Postgres.MaxConns)
	// Output: postgres 10
}

func ExampleMigrate() {
	var db *pg.DB // from pg.Open
	if db == nil {
		return
	}
	// Applies testdata/migrations/*.sql in order, once, under an advisory lock.
	if err := pg.Migrate(context.Background(), db, migrations, pg.Dir("testdata/migrations")); err != nil {
		panic(err)
	}
}

func ExampleDB_Tx() {
	var db *pg.DB // from pg.Open
	if db == nil {
		return
	}
	ctx := context.Background()
	err := db.Tx(ctx, func(ctx context.Context) error {
		// Both statements run in the transaction carried by ctx.
		if _, err := db.Exec(ctx, `UPDATE payruns SET status = 'approved' WHERE id = $1`, "run_1"); err != nil {
			return err // rolls back
		}
		_, err := db.Exec(ctx, `INSERT INTO payslips (id, payrun_id) VALUES ($1, $2)`, "ps_1", "run_1")
		return err
	})
	fmt.Println(err)
}

func ExampleDB_TryLock() {
	var db *pg.DB // from pg.Open
	if db == nil {
		return
	}
	release, ok, err := db.TryLock(context.Background(), "outbox-relay")
	defer release()
	if err != nil || !ok {
		return // another replica is relaying
	}
	// ... only one replica gets here at a time
}
