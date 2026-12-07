# Gokoda events

**Gokoda** = **Go** + **okada**, the motorbike taxi that gets you anywhere in Salone (Sierra Leone): quick, light, and through any traffic.

`github.com/gokoda/plug/events` says, in one place, which topic each domain event is published to and how it is encoded there: JSON, or one protobuf message per topic.

```sh
go get github.com/gokoda/plug/events
```

## Publishing

A service's `api/eventapi` package declares its topics:

```go
package eventapi

const Topic = "persistent://acme/catalogue/catalogue-events-v1"

func Module() gokoda.Module {
	return events.Module(
		events.Topic(Topic, events.Proto(encode, nil),
			purpose.Created{}, purpose.Updated{}, purpose.Retired{},
		),
	)
}

// encode turns a domain event into the topic's protobuf envelope.
func encode(e ddd.Event) (*cataloguev1.CatalogueEvent, error) {
	switch e := e.(type) {
	case purpose.Created:
		return &cataloguev1.CatalogueEvent{Event: &cataloguev1.CatalogueEvent_PurposeCreated{…}}, nil
	// …
	}
	return nil, events.ErrSkip
}
```

Add `eventapi.Module()` to the service next to `porm.Module(…, porm.WithRelay())` and `pulsar.Module(pulsar.WithPublisher(eventapi.Topic))`. Nothing else changes:

- `porm` encodes the events of every saved aggregate with the topic's codec, into the outbox, in the same transaction.
- The pulsar publisher sends each message to its event's topic, and opens every declared topic at start-up.
- The domain stays plain: events are structs with an `EventName`, with no tags or protobuf.

An event that isn't listed on any topic fails the save, naming the event, so nothing is published by accident.

## Consuming

A consumer declares the other service's topic with a decode function that turns the wire message into its own event types. It lists no events:

```go
events.Module(events.Topic(catalogueTopic, events.Proto(nil, decode)))

func decode(m *cataloguev1.CatalogueEvent) (ddd.Event, error) {
	switch e := m.Event.(type) {
	case *cataloguev1.CatalogueEvent_PurposeCreated:
		return PurposeAdded{ID: e.PurposeCreated.Purpose.Id}, nil
	}
	return nil, events.ErrSkip // cases this service doesn't need
}
```

Its handlers take those types, as with JSON events:

```go
func (h *Handlers) Register(m *event.Mux) {
	event.Handle(m, h.purposeAdded) // func(ctx context.Context, e PurposeAdded) error
}
```

`pulsar.WithEventConsumer` decodes with the catalog. The decoded event's name chooses the handler, so the consumer's names don't have to match the publisher's.

## Codecs

| Codec | Writes | Decodes |
| --- | --- | --- |
| `events.JSON()` | each event as JSON | into the event types listed in the `Topic` |
| `events.Proto(encode, decode)` | one protobuf message type `M` per topic, built by `encode` | `decode` builds the consumer's event from `M` |

Either function of `Proto` may be nil on the side that doesn't need it. Returning `events.ErrSkip`, or a nil message or event, drops the event without failing. Messages carry a `content-type` header (`application/json` or `application/x-protobuf`).

## Rules

- An event can be on one topic only.
- A topic is declared once.
- Messages from topics the catalog doesn't know are decoded as JSON into the handler's type, as without a catalog.
- `events.New(…)` builds the same `*events.Catalog` without the module, for tests and services that wire things by hand: it is an `event.Encoder` (`porm.WithEncoder`), an `event.Decoder` (`event.WithDecoder`) and an `event.Router` (`pulsar.WithRouter`).

## License

MIT
