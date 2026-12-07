# Changelog

All notable changes to `github.com/gokoda/plug/grpc-server`. Versions follow [semantic versioning](https://semver.org); before v1, a minor version may change the API.

## v0.1.1 (2026-12-07)

### Changed

- Requires core v0.3.0 (was v0.1.0); no API change. Services get core's pretty terminal logs and start-up banner.

## v0.1.0 (2026-12-06)

First release.

`github.com/gokoda/plug/grpc-server` (package `grpcserver`) runs gRPC services as an `app.Component`, with interceptors for request IDs, logging, panic recovery and `errs` → status codes, a pluggable auth hook, and the standard gRPC health service fed by the app's health registry.
