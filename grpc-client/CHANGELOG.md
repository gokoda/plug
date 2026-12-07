# Changelog

All notable changes to `github.com/gokoda/plug/grpc-client`. Versions follow [semantic versioning](https://semver.org); before v1, a minor version may change the API.

## v0.1.1 (2026-12-07)

### Changed

- Requires core v0.3.0 (was v0.1.0); no API change. Services get core's pretty terminal logs and start-up banner.

## v0.1.0 (2026-12-06)

First release.

`github.com/gokoda/plug/grpc-client` (package `grpcclient`) connects to gRPC services: a connection that works with generated clients and plugs into `app.App`, with request ID and caller propagation, a default deadline, retries of `UNAVAILABLE`, logging, and status codes turned back into `errs` kinds.
