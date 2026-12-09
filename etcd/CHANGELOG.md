# Changelog

All notable changes to `github.com/gokoda/plug/etcd`. Versions follow [semantic versioning](https://semver.org); before v1, a minor version may change the API.

## v0.1.0 (2026-12-09)

First release: service discovery on etcd for Gokoda services.

- `Client`, a component (`Open`, `Start`, `Stop`, health check, `Raw`), is a `core/discovery.Registry` and `discovery.Resolver`. Endpoints are JSON at `<prefix>/<service>/<protocol>/<instance ID>`, attached to one lease per client: kept alive while the process runs, revoked on `Stop`, expired after `TTL` (10s) if it dies, and taken out again with all endpoints if the lease is lost.
- `Watch` sends the complete list now and after every change, and keeps following through reconnects, leader loss and compaction, until its context ends or the client stops.
- `Module()` reads `ETCD_ENDPOINTS`, `ETCD_USERNAME`, `ETCD_PASSWORD`, `ETCD_TLS*`, `ETCD_DIAL_TIMEOUT`, `ETCD_PREFIX` and `ETCD_TTL`, and provides the client as the service's `discovery.Registry` and `discovery.Resolver`, so the gRPC and HTTP servers register themselves and clients can use `discovery:///` targets.
- Requires core v0.6.0.
