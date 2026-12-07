# Changelog

All notable changes to `github.com/gokoda/plug/pulsar`. Versions follow [semantic versioning](https://semver.org); before v1, a minor version may change the API.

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
