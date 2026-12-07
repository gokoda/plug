# Changelog

All notable changes to `github.com/gokoda/plug/es`. Versions follow [semantic versioning](https://semver.org); before v1, a minor version may change the API.

## v0.1.1 (2026-12-07)

### Changed

- Requires core v0.3.0 (was v0.1.0); no API change. Services get core's pretty terminal logs and start-up banner.

## v0.1.0 (2026-12-06)

First release.

`github.com/gokoda/plug/es` connects a service to Elasticsearch: a client that plugs into `app.App`, typed indexes, keyset paging, a background bulk indexer, small query builders, and errors mapped to `errs` kinds.
