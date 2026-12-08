# Changelog

All notable changes to `github.com/gokoda/plug/nats`. Versions follow [semantic versioning](https://semver.org); before v1, a minor version may change the API.

## v0.2.0 (2026-12-08)

- Broadcast consumers: `ConsumerConfig.Broadcast` gives each consumer every message of its topics, for in-memory cache invalidation across replicas. Each consumer reads every partition through its own ephemeral, in-memory JetStream consumer, starting at new messages, with acknowledgement policy none: handler and decoding failures are logged and dropped, never retried or dead-lettered. Messages are handled one at a time per topic, so per-key order holds. The consumer is recreated where it left off after a reconnect or if the server drops it, deleted on `Stop`, and removed by the server after `ConsumerConfig.InactiveThreshold` (default 1m) when its replica dies. `Subscription` becomes a name prefix with a random suffix. Works with `NewEventConsumer` and `nats.WithEventConsumer`.
- `membus.SubscribeBroadcast` and `membus.SubscribeEventsBroadcast`: every subscriber gets every message, whatever its subscription name, and failures are dropped.

## v0.1.0 (2026-12-08)

First release: NATS JetStream for Gokoda services, mirroring `plug/pulsar`.

- `Open`, `Client` (connects on `Start`, drains on `Stop`, health check, `app.Fail` when the connection closes for good) and `Config` from `NATS_*`.
- Topics map to streams and subjects by a fixed rule (`persistent://t/ns/name` → stream `T_NS`, subjects `t.ns.name.<partition>`); streams are created and updated at start-up with `ENSURE_STREAMS`.
- `NewProducer[T]` with `Send` and `SendMessage`, waiting for the JetStream ack; JSON, Proto, Raw and String codecs; deduplication by message ID; `DeliverAt` through message schedules (NATS 2.12+).
- `NewConsumer` with the Pulsar result table (ack, dead-letter and terminate, redeliver with exponential backoff, dead-letter after `MaxRedeliveries`) and per-key ordering across replicas through partitioned subjects and one in-flight message per partition.
- `NewPublisher` (a `core/event.Publisher`, deduplicated by event ID), `NewEventConsumer`, `ToEvent`, and `WithRouter` for `plug/events`.
- `Module` with `WithPublisher` and `WithEventConsumer`, using the service's `plug/events` catalog when there is one.
- Producer and consumer spans with trace context in headers; request IDs carried through `core/meta`.
- `nats/membus`: an in-memory fake with the same API as `pulsar/membus`.
