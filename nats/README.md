# Gokoda nats

**Gokoda** = **Go** + **okada**, the motorbike taxi that gets you anywhere in Salone (Sierra Leone): quick, light, and through any traffic.

`github.com/gokoda/plug/nats` connects a service to NATS JetStream: typed producers and consumers, pluggable codecs, dead-lettering, per-key ordering across replicas, deduplication, request ID and trace propagation, a `core/event.Publisher` for the outbox, and `membus`, an in-memory fake for unit tests.

It mirrors [`plug/pulsar`](../pulsar): the same names, options and handling rules. NATS with JetStream runs in about 50 MB of memory where Pulsar standalone needs 1 to 1.5 GB, which matters for small deployments.

```sh
go get github.com/gokoda/plug/nats
```

## Quick start

```go
client, err := nats.Open(ctx, cfg.NATS)                            // NATS_URL, …
payslips := nats.NewProducer[Payslip](client, "payslips")          // payslips.Send(ctx, key, slip)
mailer := nats.NewConsumer(client, nats.ConsumerConfig{Topic: "payslips", Subscription: "mailer"},
	func(ctx context.Context, m nats.Message[Payslip]) error {
		return mail(ctx, m.Value)                                   // nil acks; an error retries
	})
events := nats.NewPublisher(client, "payroll-events")              // a core/event.Publisher
a.Add(client, payslips, mailer, events, porm.NewRelay(db, events)) // outbox → NATS
```

In a gokoda service:

```go
nats.Module(
	nats.WithPublisher(eventapi.Topic),
	nats.WithEventConsumer(nats.ConsumerConfig{Topic: "…", Subscription: "search"}, &eventapi.Handlers{}),
)
```

## Handling results

| Handler returns | What happens |
| --- | --- |
| `nil` | acknowledged |
| `errs.KindInvalid` error, or a payload the codec can't decode | sent straight to the dead-letter topic (reason in `x-dead-reason`), then terminated |
| any other error, or a panic | redelivered after an exponential backoff (`NackMinDelay` 1s → `NackMaxDelay` 1m); after `MaxRedeliveries` (10) dead-lettered |

The dead-letter topic defaults to `<topic>-<subscription>-DLQ`. [Broadcast consumers](#broadcast-consumers) differ: they drop failed messages. Slow handlers are fine: the consumer tells JetStream a message is still in progress every 10 seconds.

## Topics, streams and subjects

Topics keep their Pulsar-style names and map to JetStream by a fixed rule:

| Topic | Stream | Subjects |
| --- | --- | --- |
| `persistent://acme/payroll/payroll-events` | `ACME_PAYROLL`, covering `acme.payroll.>` | `acme.payroll.payroll-events.<partition>` |
| `payslips` | `PAYSLIPS`, covering `payslips.>` | `payslips.<partition>` |

A namespace's topics and their dead-letter topics share one stream. `non-persistent://` maps like `persistent://`, since JetStream always stores. Names may not contain dots, spaces, `*` or `>`.

With `ENSURE_STREAMS` (on by default), each stream is created at start-up when it's missing: file storage, `STREAM_MAX_AGE` retention, `STREAM_REPLICAS` replicas, a `DUPLICATE_WINDOW` for deduplication, and message schedules enabled. An existing stream's settings are brought up to date. Without it, the streams must exist.

## Ordering

Messages with the same key are handled in the order they were sent, one at a time, however many replicas share the subscription. This is the guarantee Pulsar's `key_shared` gives:

- Each topic has `PARTITIONS` partitions (8). The key's hash picks the partition, so a key's messages always share one, in order. The count is stored on the stream, so publishers and consumers can't disagree.
- A subscription has one durable consumer per partition, shared by all replicas, that hands out the partition's next message only once the current one is acknowledged or terminated. A message waiting to be retried still counts, so retries don't let later messages overtake it.

The limits:

- A message that keeps failing holds up the other keys in its partition until it succeeds or is dead-lettered. With the defaults, that's 10 retries over about 6 minutes. Other partitions carry on.
- A subscription handles at most `PARTITIONS` messages at once across all replicas. `Concurrency` caps how many of those one replica runs.
- Replicas take partitions as they ask for messages, so work spreads across them, but not evenly.
- A stream's partition count never changes; `PARTITIONS` only applies to streams created afterwards.
- Messages without a key are spread by message ID and have no order.

## Broadcast consumers

A subscription shares its messages: each goes to one replica. An in-memory cache needs the opposite, every replica seeing every invalidation. Set `Broadcast`:

```go
nats.WithEventConsumer(nats.ConsumerConfig{Topic: authevents.Topic, Subscription: "cache", Broadcast: true}, &invalidation.Handlers{})

// or directly
nats.NewConsumer(client, nats.ConsumerConfig{Topic: "auth-events", Subscription: "cache", Broadcast: true}, handler)
```

Each broadcast consumer has its own ephemeral JetStream consumer, so every replica gets every message:

- **New messages only.** It starts after the last message in the stream when it starts, and nothing before that is replayed.
- **Nothing left on the server.** `Stop` deletes the consumer. A replica that dies or is redeployed without stopping has its consumer removed by the server after `InactiveThreshold` (1 minute) without activity.
- **No retries.** Acknowledgement policy none: a handler error, a panic or a payload the codec can't decode is logged and the message dropped. There is no redelivery and no dead-letter topic. `MaxRedeliveries`, `DeadLetterTopic`, `NackMinDelay`, `NackMaxDelay`, `FromLatest` and `WithConsumerConfig` don't apply.
- **In order.** One consumer reads every partition of a topic, in stream order, and handles its messages one at a time, so each key's messages stay in order. `Concurrency` (1) caps how many topics' messages run at once.
- **Reconnects.** After a reconnect, missed heartbeats, or the server dropping the consumer (a restart loses it, since it is kept in memory), the consumer is recreated where it left off, so messages stored meanwhile still arrive.
- **Names.** `Subscription` is still required and becomes a prefix: each consumer is named `<subscription>-<random>`, in its component name, logs and spans, and on the server as `<subscription>-<random>_<topic name>_<n>_<n>`.

Messages sent while a replica is down are not delivered to it when it comes back, as a new consumer. A cache should expire entries on its own too, as a backstop.

In `membus`, `membus.SubscribeBroadcast` and `membus.SubscribeEventsBroadcast` do the same: the subscriber gets every message whatever its subscription name, and failures are dropped.

## Deduplication

Every message has a JetStream message ID: the event ID for a `Publisher`, or `Message.ID` for a `Producer` (a new ID if empty). JetStream stores one message per ID within the `DUPLICATE_WINDOW` (2 minutes), so retried sends, or an outbox relay resending after a crash, aren't duplicated.

## Scheduled delivery

`producer.SendMessage(ctx, nats.Message[T]{Value: v, DeliverAt: when})` delays delivery until `when`, to the second, using JetStream message schedules. These need NATS 2.12 or later; older servers return an `errs.KindInvalid` error. `membus` delivers at once.

## Codecs

`nats.JSON[T]()` (default), `nats.Proto[*pb.Msg]()`, `nats.Raw()`, `nats.String()`, or any `Codec[T]`: pass `WithCodec` to producers and `WithConsumerCodec` to consumers.

## Tracing

Sends get a producer span and carry the trace context in message headers; handlers run in a consumer span that continues it. Messages relayed from the porm outbox keep the trace of the request that recorded them. Spans are no-ops until `github.com/gokoda/plug/telemetry` installs a provider.

## Events

`NewPublisher` sends `core/event` messages (ID and name as the `event-id` and `event-name` headers, the key in `x-key`), so the porm outbox relay publishes through NATS. `NewEventConsumer(client, cfg, mux)` dispatches them to a `core/event.Mux`.

With [`plug/events`](../events), the service's catalog decides each event's topic and encoding, and `nats.Module` follows it: `WithPublisher` routes each event to its topic (`""` for no default topic), and `WithEventConsumer` decodes with the catalog.

## Testing without NATS

```go
bus := membus.New()
payslips := membus.NewProducer[Payslip](bus, "payslips")
membus.Subscribe(bus, "payslips", "mailer", handler)   // the same nats.Handler
_ = payslips.Send(ctx, "emp_1", slip)                  // delivered before Send returns
bus.DeadLetters("payslips")
```

`nats/membus` has the same API as `pulsar/membus`, plus `SubscribeBroadcast` and `SubscribeEventsBroadcast` for broadcast consumers. Depend on `interface{ Send(ctx context.Context, key string, v T) error }` in services: `*nats.Producer[T]` and `*membus.Producer[T]` both satisfy it. `bus.Publisher(topic)` and `membus.SubscribeEvents` cover events.

## Configuration

With `nats.Module`, these are read with the `NATS_` prefix:

| Variable | Default | |
| --- | --- | --- |
| `URL` | `nats://localhost:4222` | comma-separated for a cluster; `tls://`, `ws://` and `wss://` also work |
| `CREDS_FILE`, `TOKEN`, `NKEY_SEED_FILE` | | authentication |
| `TLS_CA_FILE` | | trust a private CA |
| `CONNECTION_TIMEOUT` | 10s | |
| `MAX_RECONNECTS` | -1 (forever) | after that the app shuts down |
| `RECONNECT_WAIT` | 2s | |
| `ENSURE_STREAMS` | true | create and update streams at start-up |
| `STREAM_MAX_AGE` | 168h (7 days) | |
| `STREAM_REPLICAS` | 1 | |
| `DUPLICATE_WINDOW` | 2m | |
| `PARTITIONS` | 8 | for new streams |

The client is a component: `Start` connects, `Stop` drains, and it is a health check. Disconnects and reconnects are logged; a connection that closes for good shuts the app down via `app.Fail`.

## Switching from Pulsar

In the module list, `pulsar.Module(…)` becomes `nats.Module(…)`, with the same options. Handlers, `plug/events`, porm and the domain don't change. In the environment, `PULSAR_URL` becomes `NATS_URL`; drop `PULSAR_CREATE_TOPICS` and `PULSAR_CREATE_TENANTS`, since streams are created by `NATS_ENSURE_STREAMS`. Topic names stay the same.

What behaves differently:

- **Ordering:** per key, through partitions (see [Ordering](#ordering)). A failing message holds up its partition, not just its key, and throughput is bounded by the partition count.
- **Subscription modes:** there are none. Every subscription behaves like `key_shared`; `Mode` and `TopicsPattern` don't exist.
- **Retries:** redelivery delays are kept per message by the consumer, and `MaxRedeliveries` is enforced by the consumer, not the broker.
- **Deduplication** is built in, by message ID, which Pulsar does only when the namespace enables it.
- **Delayed delivery** needs NATS 2.12 or later and is precise to the second.
- **Message IDs** on received messages are `<stream>:<sequence>`.
- **Schema registry:** NATS has none, so there are no `JSONSchema` or `ProtoSchema` codecs; use `JSON` or `Proto`.

## License

MIT
