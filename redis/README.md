# Gokoda redis

**Gokoda** = **Go** + **okada**, the motorbike taxi that gets you anywhere in Salone (Sierra Leone): quick, light, and through any traffic.

`github.com/gokoda/plug/redis` connects a service to Redis (single server, cluster or Sentinel) behind a small `Store` interface, with typed cache helpers, idempotency keys and an in-memory fake.

```sh
go get github.com/gokoda/plug/redis
```

## Quick start

```go
rdb, err := redis.Open(ctx, cfg.Redis)                    // PAYRUN_REDIS_ADDRS, …
a.Add(rdb)                                                // pings on start, closes on stop

bal, err := cache.GetOrLoad(ctx, rdb, "balance:"+id, time.Minute, loadBalance)
tr, err := idem.Do(ctx, rdb, "transfer:"+key, 24*time.Hour, createTransfer)
```

## Cache (`redis/cache`)

`Get[T]`, `Set`, `Delete` and `GetOrLoad[T]` store JSON values. `GetOrLoad` is cache-aside with one load per key per process under concurrent misses; if Redis is down it loads from the origin (and logs a warning) instead of failing. Loader errors are not cached; cached values that no longer decode are treated as misses.

## Idempotency (`redis/idem`)

`idem.Do[T]` runs a function once per key and replays its stored result to retries; a duplicate that arrives while the first is running gets `errs.KindConflict` with code `idempotency_in_progress` (409), and a failure releases the key. `idem.Claim` is a plain `SET NX` with TTL for "process this once".

## Testing

`memredis.New()` is an in-memory `redis.Store` with TTLs and `Advance(d)` to move its clock. Depend on `redis.Store` where you want to swap it in.

## Errors and tracing

A missing key is `errs.KindNotFound`; connection failures, timeouts and a full pool are `errs.KindUnavailable`. Each command gets an OpenTelemetry span (names only, never keys or values), a no-op until `plug/telemetry` installs a provider.

## Configuration

`ADDRS` (`localhost:6379`; several for a cluster), `MASTER_NAME` (Sentinel), `USERNAME`, `PASSWORD`, `DB`, `TLS`, `KEY_PREFIX`, `POOL_SIZE`, `MIN_IDLE_CONNS`, `DIAL_TIMEOUT` (5s), `READ_TIMEOUT` / `WRITE_TIMEOUT` (3s).

## License

MIT
