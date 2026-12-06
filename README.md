# Gokoda plug

**Gokoda** = **Go** + **okada**, the motorbike taxi that gets you anywhere in Salone (Sierra Leone): quick, light, and through any traffic.

`github.com/gokoda/plug` holds the infrastructure adapters of the Gokoda toolkit. Each adapter is its own Go module, so a service only pulls in the drivers it imports.

| Module | Package | What it gives you |
| --- | --- | --- |
| `github.com/gokoda/plug/pg` | `pg` | Postgres pool, transactions in the context, migrations, advisory locks, errors mapped to `errs` kinds |

Every adapter loads its `Config` with `github.com/gokoda/core/config`, plugs into `app.App` as a component, and maps driver errors to `github.com/gokoda/core/errs` kinds.

## License

MIT
