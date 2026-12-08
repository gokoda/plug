// Package nats connects a service to NATS JetStream with typed producers
// and consumers, pluggable codecs, dead-lettering and app.App lifecycle. It
// mirrors github.com/gokoda/plug/pulsar: the same names, options and
// handling rules, so a service switches broker by changing its module list
// and environment.
//
//	client, err := nats.Open(ctx, cfg.NATS)
//	payslips := nats.NewProducer[Payslip](client, "payslips")
//	mailer := nats.NewConsumer(client, nats.ConsumerConfig{Topic: "payslips", Subscription: "mailer"},
//		func(ctx context.Context, m nats.Message[Payslip]) error {
//			return send(ctx, m.Value) // nil acks; an error redelivers with backoff
//		})
//	a.Add(client, payslips, mailer)
//
// # Topics, streams and subjects
//
// Topics keep their Pulsar-style names. A topic maps to a JetStream stream
// and subjects by a fixed rule:
//
//	persistent://acme/payroll/payroll-events
//	  stream ACME_PAYROLL, covering acme.payroll.>
//	  subjects acme.payroll.payroll-events.<partition>
//	payslips (a plain name)
//	  stream PAYSLIPS, covering payslips.>
//	  subjects payslips.<partition>
//
// A namespace's topics, and their dead-letter topics, share one stream.
// Each part of a name must be a valid subject token: no dots, spaces, '*'
// or '>'. With EnsureStreams (the default under config.Load), streams are
// created at start-up, file-backed, with the configured retention,
// replicas and deduplication window.
//
// # Per-key ordering
//
// Messages with the same key are handled in the order they were sent, by
// one handler at a time, however many replicas share the subscription, as
// Pulsar's key_shared subscriptions do. It works like this:
//
//   - A topic has a fixed number of partitions (Config.Partitions, 8 by
//     default). The publisher hashes the key to pick one and publishes to
//     its subject, so a key's messages always share a partition, in order.
//     The count is stored on the stream, so every publisher and consumer
//     uses the stream's count rather than its own setting.
//   - A subscription has one durable pull consumer per partition, shared by
//     all replicas, with MaxAckPending 1: JetStream hands out a partition's
//     next message only after the current one is acknowledged or
//     terminated. A message waiting for redelivery counts as unacknowledged,
//     so a retry holds its partition back too.
//
// The limits:
//
//   - A message that keeps failing holds up every key in its partition until
//     it succeeds or, after MaxRedeliveries (by default 10 tries backing off
//     from 1s to 1m, about 6 minutes), is dead-lettered. Other partitions
//     carry on.
//   - Each partition handles one message at a time, so a subscription
//     handles at most Partitions messages at once across all replicas, each
//     paying a round trip to the server. Concurrency limits how many of
//     those one replica runs.
//   - Replicas take partitions as they ask for messages, not by assignment:
//     work spreads across replicas, but not evenly.
//   - Changing the partition count of an existing stream would move keys
//     between partitions, so it is never done; Partitions only applies to
//     new streams.
//   - Messages without a key are spread over partitions by message ID and
//     have no order.
//
// # Handling results
//
// A handler error of kind errs.KindInvalid (and a payload that can't be
// decoded) can never succeed, so the message goes straight to the
// dead-letter topic and is terminated; other errors redeliver it after an
// exponential backoff, and after MaxRedeliveries it is dead-lettered too.
// Slow handlers are fine: the consumer tells JetStream the message is in
// progress every 10 seconds.
//
// # Broadcast consumers
//
// A subscription shares its messages between replicas. With
// ConsumerConfig.Broadcast, each consumer gets every message instead, as an
// in-memory cache needs for invalidation:
//
//	nats.WithEventConsumer(nats.ConsumerConfig{Topic: t, Subscription: "cache", Broadcast: true}, handlers)
//
// Each broadcast consumer reads each topic through its own ephemeral,
// in-memory JetStream consumer, covering every partition:
//
//   - It starts after the last message stored when it starts.
//   - Its acknowledgement policy is none: a handler error, a panic or a
//     payload that doesn't decode is logged and the message dropped, never
//     redelivered or dead-lettered.
//   - A topic's messages are handled one at a time, in stream order, so
//     each key's messages stay in order.
//   - After a reconnect, missed heartbeats, or the server dropping the
//     consumer, it is recreated where it left off.
//   - Stop deletes it from the server; if the replica dies instead, the
//     server removes it after InactiveThreshold (1 minute) without activity.
//   - Subscription is a name prefix: the consumer is named
//     <subscription>-<random suffix> in logs and spans.
//
// # Deduplication
//
// Every message carries a JetStream message ID (Nats-Msg-Id): the event ID
// for a Publisher, Message.ID or a new ID for a Producer. JetStream stores a
// message once per ID within the duplicate window (2 minutes), so a retried
// send, or an outbox relay sending again after a crash, isn't duplicated.
//
// # Delayed delivery
//
// Message.DeliverAt uses JetStream message schedules, which need NATS 2.12
// or later: the message waits in the stream and is published to its
// partition at that time, to the second. On older servers, sending with
// DeliverAt returns an errs.KindInvalid error.
//
// # Events
//
// Publisher adapts NATS to core/event.Publisher, so the porm outbox relay
// publishes domain events through it, and NewEventConsumer feeds them to a
// core/event.Mux. With github.com/gokoda/plug/events, the publisher routes
// each event to its topic and consumers decode with the catalog, as with
// Pulsar. For unit tests, nats/membus provides in-memory producers,
// subscriptions (shared or broadcast) and a publisher with the same
// semantics.
package nats
