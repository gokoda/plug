# Changelog

All notable changes to `github.com/gokoda/plug/http-client`. Versions follow [semantic versioning](https://semver.org); before v1, a minor version may change the API.

## v0.1.1 (2026-12-07)

### Changed

- Requires core v0.3.0 (was v0.1.0); no API change. Services get core's pretty terminal logs and start-up banner.

## v0.1.0 (2026-12-06)

First release.

`github.com/gokoda/plug/http-client` (package `httpclient`) calls HTTP APIs: typed JSON helpers, retries with backoff for safe requests, request ID propagation, and error responses turned back into `errs` kinds.
