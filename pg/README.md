# Gokoda pg

**Gokoda** = **Go** + **okada**, the motorbike taxi that gets you anywhere in Salone (Sierra Leone): quick, light, and through any traffic.

`github.com/gokoda/plug/pg` connects a service to Postgres: a pgx pool that plugs into `app.App`, transactions carried in the context, goose migrations from an `embed.FS`, advisory locks, and driver errors mapped to `errs` kinds.

```sh
go get github.com/gokoda/plug/pg
```

## Quick start

```go
//go:embed migrations/*.sql
var migrations embed.FS

db, err := pg.Open(ctx, cfg.Postgres)            // cfg loaded with config.Load; PAYRUN_PG_URL, …
err = pg.Migrate(ctx, db, migrations)            // goose, one replica at a time
a.Add(db)                                         // Start pings with retry, Stop closes the pool

err = db.Tx(ctx, func(ctx context.Context) error { // every db call with this ctx joins the tx
	_, err := db.Exec(ctx, `UPDATE payruns SET status = $1 WHERE id = $2`, "approved", id)
	return err
})
```

## Configuration

| Variable (with `env:"PG"` under prefix `PAYRUN`) | Default | Meaning |
| --- | --- | --- |
| `PAYRUN_PG_URL` | standard `PG*` variables | `postgres://user:pass@host:5432/db` (masked by `config.Describe`) |
| `PAYRUN_PG_SCHEMA` | | `search_path`; `Migrate` creates it |
| `PAYRUN_PG_MAX_CONNS` / `_MIN_CONNS` | 10 / 0 | pool size |
| `PAYRUN_PG_MAX_CONN_LIFETIME` / `_MAX_CONN_IDLE_TIME` | 1h / 30m | connection recycling |
| `PAYRUN_PG_CONNECT_TIMEOUT` | 5s | per connection attempt |
| `PAYRUN_PG_STATEMENT_TIMEOUT` | server default | timed-out queries return `errs.KindUnavailable` |
| `PAYRUN_PG_APP_NAME` | | shown in `pg_stat_activity` |
| `PAYRUN_PG_SIMPLE_PROTOCOL` | false | for PgBouncer in transaction mode |

## Errors

| Postgres | `errs` kind |
| --- | --- |
| no rows | not found |
| unique / exclusion violation | conflict, with detail `constraint` |
| serialization failure, deadlock | conflict, code `retry_transaction` |
| foreign key violation | precondition, with detail `constraint` |
| not null, check, invalid input | invalid |
| connection errors, shutdown, overload, statement timeout | unavailable |

## Transactions

`db.Tx` retries the whole function (3 attempts by default, `pg.Attempts(n)`, `pg.NoRetry`) when the transaction hits a serialization failure or deadlock, so keep calls to other systems out of it. A `db.Tx` inside another becomes a savepoint: if it fails, only its own changes are undone and the outer function decides what to do.

## Tips

- Use `text COLLATE "C"` for ID columns so they sort by byte order, matching `github.com/gokoda/ids`.
- `db.TryLock(ctx, "job")` takes a session advisory lock for single-replica work; `db.TxLock(ctx, key)` serialises work on one entity inside a transaction.
- `pg.MigrateDown(ctx, db, fsys, steps)` rolls back the newest migrations; `pg.MigrationVersion` reports the current version.
- `pg.WithPoolConfig` gives you the pgx pool config to register types or add a tracer; `db.Pool()` is the raw pool.

## License

MIT
