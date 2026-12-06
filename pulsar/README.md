# Gokoda pulsar

**Gokoda** = **Go** + **okada**, the motorbike taxi that gets you anywhere in Salone (Sierra Leone): quick, light, and through any traffic.

`github.com/gokoda/plug/pulsar` connects a service to Apache Pulsar: typed producers and consumers, pluggable codecs, dead-lettering, request ID propagation, a `core/event.Publisher` for the outbox, and `membus`, an in-memory fake for unit tests.

```sh
go get github.com/gokoda/plug/pulsar
```

## Quick start

```go
client, err := pulsar.Open(ctx, cfg.Pulsar)                        // PAYRUN_PULSAR_URL, …
payslips := pulsar.NewProducer[Payslip](client, "payslips")        // payslips.Send(ctx, key, slip)
mailer := pulsar.NewConsumer(client, pulsar.ConsumerConfig{Topic: "payslips", Subscription: "mailer"},
	func(ctx context.Context, m pulsar.Message[Payslip]) error {
		return mail(ctx, m.Value)                                   // nil acks; an error retries
	})
events := pulsar.NewPublisher(client, "payroll-events")            // a core/event.Publisher
a.Add(client, payslips, mailer, events, porm.NewRelay(db, events)) // outbox → Pulsar
```

## Handling results

| Handler returns | What happens |
| --- | --- |
| `nil` | acknowledged |
| `errs.KindInvalid` error, or a payload the codec can't decode | sent straight to the dead-letter topic (reason in `x-dead-reason`) |
| any other error, or a panic | nacked and redelivered with exponential backoff (`NackMinDelay` 1s → `NackMaxDelay` 1m); after `MaxRedeliveries` (10) dead-lettered |

The dead-letter topic defaults to `<topic>-<subscription>-DLQ`.

## Consumers

`ConsumerConfig` takes `Topic`, `Topics` or a `TopicsPattern` (a regular expression over one namespace, picking up new topics as they appear), a required `Subscription`, and `Mode`: `key_shared` (default; per-key order across replicas), `shared`, `failover` or `exclusive`. `Concurrency` handles several messages at once while keeping messages with the same key in order. New subscriptions start from the oldest retained message unless `FromLatest` is set. If receiving fails, the app shuts down via `app.Fail`; `Stop` lets messages in hand finish.

## Scheduled delivery

`producer.SendMessage(ctx, pulsar.Message[T]{Value: v, DeliverAt: when})` delays delivery until `when` for `shared` and `key_shared` subscriptions (`membus` delivers at once).

## Codecs

`pulsar.JSON[T]()` (default), `pulsar.Proto[*pb.Msg]()`, `pulsar.Raw()`, `pulsar.String()`, or any `Codec[T]`: pass `WithCodec` to producers and `WithConsumerCodec` to consumers.

## Schema registry

`pulsar.JSONSchema[T]()` and `pulsar.ProtoSchema[*pb.Msg]()` encode like `JSON` and `Proto` and also register the schema with the broker (an Avro definition derived from `T`'s JSON fields, or the protobuf descriptor). The broker stores it per topic and rejects producers and consumers with an incompatible schema, according to the namespace's compatibility strategy.

```go
payslips := pulsar.NewProducer(client, "payslips", pulsar.WithCodec(pulsar.JSONSchema[Payslip]()))
```

## Tracing

Sends get a producer span and carry the trace context in message properties; handlers run in a consumer span that continues it. Messages relayed from the porm outbox keep the trace of the request that recorded them. Spans are no-ops until `github.com/gokoda/plug/telemetry` installs a provider.

## Events

`NewPublisher` sends `core/event` messages (ID and name as the `event-id` / `event-name` properties, key as the Pulsar key), so the porm outbox relay publishes through Pulsar. `NewEventConsumer(client, cfg, mux)` dispatches them to a `core/event.Mux`.

## Testing without Pulsar

```go
bus := membus.New()
payslips := membus.NewProducer[Payslip](bus, "payslips")
membus.Subscribe(bus, "payslips", "mailer", handler)   // the same pulsar.Handler
_ = payslips.Send(ctx, "emp_1", slip)                  // delivered before Send returns
bus.DeadLetters("payslips")
```

Depend on `interface{ Send(ctx context.Context, key string, v T) error }` in services: `*pulsar.Producer[T]` and `*membus.Producer[T]` both satisfy it. `bus.Publisher(topic)` and `membus.SubscribeEvents` cover events.

## Configuration

`URL` (`pulsar://localhost:6650`; `pulsar+ssl://` for TLS), `TOKEN` (JWT), `TLS_TRUST_CERTS_FILE`, `CONNECTION_TIMEOUT` (10s), `OPERATION_TIMEOUT` (30s). Topics must exist, or the cluster must allow automatic topic creation.

## License

MIT
