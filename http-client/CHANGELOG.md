# Changelog

All notable changes to `github.com/gokoda/plug/http-client`. Versions follow [semantic versioning](https://semver.org); before v1, a minor version may change the API.

## v0.2.0 (2026-12-09)

### Added

- `discovery://<service>` URLs, as the base URL or in a request: with `WithResolver(r)`, or in a gokoda service whenever it provides a `core/discovery.Resolver` (such as `plug/etcd`'s), each attempt goes to the next of the service's registered `http` endpoints, round-robin, so retries try another instance. Requests use plain HTTP with the service's name as `Host`. The client watches each service it calls and stops watching on `Stop`. A `discovery://` base URL without a resolver panics in `New` and fails the module; with no endpoints registered, requests fail with `errs.KindUnavailable`.

### Changed

- Requires core v0.6.0 (was v0.3.0) for `core/discovery`.
- `Module`'s client is now a component of the service, as `grpcclient.Module`'s connection is: it stops with the service, closing idle connections and its discovery watches, before the modules it depends on stop.

## v0.1.1 (2026-12-07)

### Changed

- Requires core v0.3.0 (was v0.1.0); no API change. Services get core's pretty terminal logs and start-up banner.

## v0.1.0 (2026-12-06)

First release.

`github.com/gokoda/plug/http-client` (package `httpclient`) calls HTTP APIs: typed JSON helpers, retries with backoff for safe requests, request ID propagation, and error responses turned back into `errs` kinds.
