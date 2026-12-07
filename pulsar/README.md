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

With [`plug/events`](../events), the service's catalog decides each event's topic and encoding, and the module follows it:

- `WithPublisher` routes each message to its event's topic and opens every declared topic at start-up. The topic it's given is only the default for events the catalog doesn't route; `""` means there is none, so an unrouted event is an error.
- `WithEventConsumer` decodes with the catalog, so handlers take the service's own types for another service's protobuf messages.

Without the module, the same works with `pulsar.WithRouter(catalog)` and `event.NewMux(event.WithDecoder(catalog))`. Received messages carry their topic in `event.Message.Topic`.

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

`URL` (`pulsar://localhost:6650`; `pulsar+ssl://` for TLS), `TOKEN` (JWT), `TLS_TRUST_CERTS_FILE`, `CONNECTION_TIMEOUT` (10s), `OPERATION_TIMEOUT` (30s), and the topic creation settings below. With `pulsar.Module` they are `PULSAR_URL`, `PULSAR_TOKEN`, ….

## Creating topics

Topics must exist, unless the cluster creates them on first use. For a cluster that doesn't (it fails start-up with `TopicNotFound`), set `CREATE_TOPICS`:

```sh
PULSAR_CREATE_TOPICS=true
PULSAR_TOPIC_PARTITIONS=0           # default: non-partitioned
PULSAR_ADMIN_URL=http://broker:8080 # default: URL's host on 8080 (https and 8443 for pulsar+ssl://)
PULSAR_CREATE_TENANTS=true          # local clusters only: also create a missing tenant
```

The admin URL is Pulsar's web service, not the broker port: `Open` rejects `pulsar://` and ports 6650/6651.

When a producer, publisher or consumer gets `TopicNotFound`, the client creates the topic through the admin API (and its namespace, if that is missing too) and tries once more. Topics that exist are never touched, so there is no admin call on a normal start. Consumers also create their dead-letter topic when they start, since the client opens it later, when it can't recover. The tenant must already exist, unless `CREATE_TENANTS` is set: it creates a missing tenant allowed on every cluster, which needs a superuser token, so it suits local and test clusters, where tenants aren't set up by an operator. `TOKEN` needs permission to create topics (and namespaces).

Admin calls the broker fails with a 5xx error are retried for up to a minute (from 0.5s apart, doubling to 5s, logged as warnings), so a broker that is still starting, with its load-balancer leader not yet elected, doesn't fail the service. Other errors, such as a 4xx or a wrong admin URL, fail at once. A broker that is still starting is better handled by waiting for it, though: with compose, give Pulsar a `bin/pulsar-admin brokers healthcheck` healthcheck and `depends_on: { pulsar: { condition: service_healthy } }`.

`client.CreateTopic(ctx, topic)` creates a topic on demand, whatever `CREATE_TOPICS` says.

## License

MIT
