# Changelog

All notable changes to `github.com/gokoda/plug/pulsar`. Versions follow [semantic versioning](https://semver.org); before v1, a minor version may change the API.

## v0.3.0 (2026-12-07)

### Added

- `WithRouter(r)`: the publisher sends each message to the topic an `event.Router` picks, such as the catalog of `github.com/gokoda/plug/events`, and opens all of the router's topics at start (when it lists them with `Topics()`).
- `WithPublisher` uses the service's `event.Router`, and `WithEventConsumer` its `event.Decoder`, when they are provided.
- `ToEvent` sets `event.Message.Topic` to the topic the message came from.

### Changed

- A publisher's default topic may be `""`: every message must then be routed, and one that isn't is an `errs.KindInvalid` error. Its component name is then `pulsar-publisher`.
- Requires core v0.4.0.

## v0.2.3 (2026-12-07)

### Changed

- Requires core v0.3.0 (was v0.1.0); no API change.

## v0.2.2 (2026-12-07)

### Fixed

- Topic, namespace and tenant creation retries admin calls that fail with a 5xx error, for up to a minute (0.5s apart, doubling to 5s, each logged as a warning), so a broker that is still starting, such as one whose load-balancer leader election hasn't finished, no longer fails start-up. 4xx errors and unreachable admin URLs still fail at once.

## v0.2.1 (2026-12-07)

### Added

- `Config.CreateTenants` (`PULSAR_CREATE_TENANTS`): with `CreateTopics`, a missing tenant is created too, allowed on every cluster of the instance. It needs a superuser, so it is meant for local and test clusters. Off by default; `Open` rejects it without `CreateTopics`.

### Fixed

- A missing tenant now says how to fix it: create the tenant, or set `CREATE_TENANTS`.
- `Open` rejects an admin URL that can't be the web service (not `http://` or `https://`, or the broker port 6650/6651), and admin calls that get no answer from the admin API suggest checking the admin URL, instead of a bare `EOF`.

## v0.2.0 (2026-12-07)

Topic creation for clusters that don't create topics on first use.

### Added

- `Config.CreateTopics` (`PULSAR_CREATE_TOPICS`): when a producer, publisher or consumer fails with `TopicNotFound`, the client creates the topic through the admin API, and its namespace if that is missing, then retries once. Consumers also create their dead-letter topic at start. Off by default.
- `Config.TopicPartitions` (`PULSAR_TOPIC_PARTITIONS`, default 0: non-partitioned) and `Config.AdminURL` (`PULSAR_ADMIN_URL`, default derived from `URL`: `http://host:8080`, or `https://host:8443` for `pulsar+ssl://`).
- `Client.CreateTopic(ctx, topic)` creates a topic on demand; one that exists is left alone.

### Changed

- `Open` rejects a negative `TopicPartitions`.

## v0.1.0 (2026-12-06)

First release.

- Typed `Producer[T]` and `Consumer[T]` with JSON, protobuf, raw and string codecs, and schema-registry codecs (`JSONSchema`, `ProtoSchema`).
- Dead-lettering for invalid messages and after `MaxRedeliveries`, with exponential nack backoff; per-key ordering with `Concurrency`; topic patterns; scheduled delivery.
- `Publisher` (a `core/event.Publisher` for the porm outbox relay) and `NewEventConsumer` for a `core/event.Mux`.
- Trace context and request IDs carried in message properties.
- `Module` with `WithPublisher` and `WithEventConsumer`.
- `membus`: an in-memory bus for unit tests.
