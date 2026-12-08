package nats

import (
	"context"
	"log/slog"
	"strings"

	"github.com/gokoda/core/di"
	"github.com/gokoda/core/event"
	"github.com/gokoda/core/gokoda"
)

// EventHandlers registers handlers for the events a consumer receives. Its
// exported dependency fields (use cases, ports) are injected first:
//
//	type Handlers struct {
//		Search *services.SearchService
//	}
//
//	func (h *Handlers) Register(m *event.Mux) {
//		event.Handle(m, h.payRunPaid)
//	}
type EventHandlers interface {
	Register(m *event.Mux)
}

// ModuleOption configures Module.
type ModuleOption func(b *gokoda.Binder)

// WithPublisher provides the service's event.Publisher, sending to topic.
// porm.WithRelay publishes the outbox through it. When the service provides
// an event.Router, such as the catalog of github.com/gokoda/plug/events, it
// picks each message's topic, and topic is only the default for messages it
// doesn't route ("" for none). WithTopicFunc overrides both.
func WithPublisher(topic string, opts ...PublisherOption) ModuleOption {
	return func(b *gokoda.Binder) {
		b.Provide(func(c *Client, router di.Optional[event.Router]) *Publisher {
			if r, ok := router.Get(); ok {
				opts = append([]PublisherOption{WithRouter(r)}, opts...)
			}
			return NewPublisher(c, topic, opts...)
		}, di.As[event.Publisher]())
	}
}

// WithEventConsumer consumes events published by a Publisher and
// dispatches them to the handlers. Add one per subscription. When the
// service provides an event.Decoder, such as the catalog of
// github.com/gokoda/plug/events, messages are decoded with it, so handlers
// can take the service's own event types for another service's protobuf
// messages.
//
//	nats.WithEventConsumer(nats.ConsumerConfig{Topic: events.Topic, Subscription: "search"}, &eventapi.Handlers{})
func WithEventConsumer(cfg ConsumerConfig, handlers ...EventHandlers) ModuleOption {
	return func(b *gokoda.Binder) {
		deps := make([]any, len(handlers))
		for i, h := range handlers {
			deps[i] = h
		}
		b.ProvideWith(deps, func(c *Client, decoder di.Optional[event.Decoder]) *Consumer[[]byte] {
			var opts []event.MuxOption
			if d, ok := decoder.Get(); ok {
				opts = append(opts, event.WithDecoder(d))
			}
			mux := event.NewMux(opts...)
			for _, h := range handlers {
				h.Register(mux)
			}
			return NewEventConsumer(c, cfg, mux)
		}, di.Named("consumer:"+cfg.Topic+strings.Join(cfg.Topics, ",")+":"+cfg.Subscription))
	}
}

// Module adds NATS to a gokoda service: a *Client configured from
// NATS_URL, NATS_CREDS_FILE and the other Config fields with the NATS_
// prefix, plus the publisher and consumers given as options.
//
//	nats.Module(
//		nats.WithPublisher(events.Topic),
//		nats.WithEventConsumer(nats.ConsumerConfig{Topic: "…", Subscription: "payroll"}, &eventapi.Handlers{}),
//	)
func Module(opts ...ModuleOption) gokoda.Module {
	return gokoda.NewModule("nats", func(b *gokoda.Binder) error {
		var cfg Config
		if err := b.Config("NATS", &cfg); err != nil {
			return err
		}
		b.Provide(func(ctx context.Context, logger *slog.Logger) (*Client, error) {
			return Open(ctx, cfg, WithLogger(logger))
		})
		for _, o := range opts {
			o(b)
		}
		return nil
	})
}
