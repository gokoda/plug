# Changelog

All notable changes to `github.com/gokoda/plug/grpc-server`. Versions follow [semantic versioning](https://semver.org); before v1, a minor version may change the API.

## v0.2.0 (2026-12-09)

### Added

- Service discovery: with `WithRegistry(r, service)`, or in a gokoda service whenever it provides a `core/discovery.Registry` (such as `plug/etcd`'s), the server registers its address under the service's name with protocol `grpc` once it is listening, and deregisters at the start of `Stop`, before draining. A failed registration fails `Start`.
- `Config.AdvertiseAddr` (`GRPC_SERVER_ADVERTISE_ADDR`): the address to register, when it isn't the listening one with a wildcard host replaced by the machine's address.

### Changed

- Requires core v0.6.0 (was v0.3.0) for `core/discovery`.

## v0.1.1 (2026-12-07)

### Changed

- Requires core v0.3.0 (was v0.1.0); no API change. Services get core's pretty terminal logs and start-up banner.

## v0.1.0 (2026-12-06)

First release.

`github.com/gokoda/plug/grpc-server` (package `grpcserver`) runs gRPC services as an `app.Component`, with interceptors for request IDs, logging, panic recovery and `errs` → status codes, a pluggable auth hook, and the standard gRPC health service fed by the app's health registry.
