# Gokoda http-client

**Gokoda** = **Go** + **okada**, the motorbike taxi that gets you anywhere in Salone (Sierra Leone): quick, light, and through any traffic.

`github.com/gokoda/plug/http-client` (package `httpclient`) calls HTTP APIs: typed JSON helpers, retries with backoff for safe requests, request ID propagation, and error responses turned back into `errs` kinds.

```sh
go get github.com/gokoda/plug/http-client
```

## Quick start

```go
ledger := httpclient.New(cfg.Ledger, httpclient.WithCaller("payrun")) // PAYRUN_LEDGER_BASE_URL, …
a.Add(ledger)                                                         // closes idle connections on stop

bal, err := httpclient.Get[Balance](ctx, ledger, "/balances/"+id)
if errs.Is(err, errs.KindNotFound) { … }

tr, err := httpclient.Post[NewTransfer, Transfer](ctx, ledger, "/transfers", req,
	httpclient.Header("Idempotency-Key", key))                         // safe to retry
```

`Get`, `Post`, `Put`, `Patch`, `Delete` and `Send` cover JSON APIs; `Client.Do` sends any `*http.Request` with the same headers, retries and timeouts.

## Errors

| Response | `errs` kind |
| --- | --- |
| 400, 405, 413, 415 | invalid |
| 401 / 403 | unauthenticated / forbidden |
| 404, 410 | not found |
| 409 | conflict |
| 412, 422 | precondition |
| 429 | exhausted |
| 408, 502, 503, 504, network errors, timeouts | unavailable |

When the server is a Gokoda `httpserver`, the error's code, message and details are kept, so an `insufficient_funds` precondition in one service is the same error in the next. The raw status and body are in the `*httpclient.ResponseError` cause.

## Retries

`GET`, `HEAD`, `OPTIONS`, `PUT`, `DELETE`, and any request with an `Idempotency-Key` header are retried on network errors, `429` and `502`/`503`/`504` (`RETRIES` extra attempts, 2 by default; `-1` disables). Each attempt has its own `TIMEOUT` (10s).

## Testing

`httpclient.HandlerTransport(h)` serves requests with any `http.Handler` in memory, such as a fake or an `httpserver.Server`'s `Handler()`.

## License

MIT
