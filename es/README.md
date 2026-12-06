# Gokoda es

**Gokoda** = **Go** + **okada**, the motorbike taxi that gets you anywhere in Salone (Sierra Leone): quick, light, and through any traffic.

`github.com/gokoda/plug/es` connects a service to Elasticsearch: a client that plugs into `app.App`, typed indexes, keyset paging, a background bulk indexer, small query builders, and errors mapped to `errs` kinds.

```sh
go get github.com/gokoda/plug/es
```

## Quick start

```go
client, err := es.Open(ctx, cfg.Search)                  // PAYRUN_SEARCH_ADDRESSES, …
a.Add(client)                                            // checks the cluster on start
payslips := es.NewIndex[Payslip](client, "payslips")
err = payslips.Ensure(ctx, mappings)                     // create unless it exists
err = payslips.Put(ctx, slip.ID, slip)
page, err := payslips.Search(ctx, es.Search{Query: es.Term("employee", id), Sort: es.Desc("paid_at"), Size: 20})
```

## Indexes

`Index[T]` has `Ensure`, `Put`, `Create` (conflict if the id exists), `Get`, `Delete`, `Refresh` and `Search`. `WithRefresh(es.RefreshWaitFor)` makes writes searchable before they return.

## Search and paging

`es.Search` takes a query (`Match`, `Term`, `Terms`, `Exists`, `Range(...).Gte(...)`, `Bool().Filter(...).Must(...)`, or any map in the query DSL), a sort (`es.By(es.Desc("paid_at"), es.Asc("id"))`), a size and aggregations. When a sort is given and the page is full, `Result.Next` is an opaque cursor (`search_after`) for the next page — no deep `from` offsets. End the sort with a unique field for stable pages.

## Bulk indexing

`es.NewBulk[T](client, "payslips", es.BulkConfig{})` is an `app.Component` that batches `Index`/`Delete` calls in the background and flushes everything on Stop. Rejected documents are logged and passed to `es.OnFailure`; `Stats()` counts them. Use `Index.Put` when the caller needs to know the write landed.

## Errors and tracing

404 → `errs.KindNotFound`, 409 → `KindConflict`, 400 → `KindInvalid`, 401/403 → `KindUnauthenticated`/`KindForbidden`, 429 → `KindExhausted`, 5xx and connection failures → `KindUnavailable`. `errors.As(err, &*es.ResponseError)` gives the Elasticsearch type and reason. 429 and 502–504 are retried. Requests get OpenTelemetry spans (without bodies), no-ops until `plug/telemetry` installs a provider.

## Configuration

`ADDRESSES` (`http://localhost:9200`), `USERNAME`, `PASSWORD`, `API_KEY`, `CA_CERT_FILE`, `MAX_RETRIES` (3), `REQUEST_TIMEOUT` (10s, when the context has no deadline).

## License

MIT
