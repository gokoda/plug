# Changelog

All notable changes to `github.com/gokoda/plug/http-server`. Versions follow [semantic versioning](https://semver.org); before v1, a minor version may change the API.

## v0.1.1 (2026-12-07)

### Changed

- Requires core v0.3.0 (was v0.1.0); no API change. Services get core's pretty terminal logs and start-up banner.

## v0.1.0 (2026-12-06)

First release.

`github.com/gokoda/plug/http-server` (package `httpserver`) runs an HTTP API on the standard library's `ServeMux` as an `app.Component`: graceful shutdown, request IDs, an access log, panic recovery, `/healthz` and `/readyz`, and `errs` errors written as JSON.
