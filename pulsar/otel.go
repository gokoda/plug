package pulsar

import (
	"context"

	ap "github.com/apache/pulsar-client-go/pulsar"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const instrumentation = "github.com/gokoda/plug/pulsar"

// startSend starts a producer span. Spans are no-ops until
// github.com/gokoda/plug/telemetry installs a provider.
func startSend(ctx context.Context, topic string) (context.Context, trace.Span) {
	return otel.Tracer(instrumentation).Start(ctx, "send "+topic, trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "pulsar"),
			attribute.String("messaging.operation.type", "send"),
			attribute.String("messaging.destination.name", topic),
		))
}

// injectTrace writes the span in ctx into the message properties, unless
// they already carry a trace (messages relayed from an outbox keep the
// trace of the request that recorded them).
func injectTrace(ctx context.Context, props map[string]string) {
	if props["traceparent"] != "" {
		return
	}
	otel.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(props))
}

// startProcess starts a consumer span that continues the producer's trace.
func startProcess(ctx context.Context, m ap.Message, subscription string) (context.Context, trace.Span) {
	ctx = otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(m.Properties()))
	topic := baseTopic(m.Topic())
	return otel.Tracer(instrumentation).Start(ctx, "process "+topic, trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "pulsar"),
			attribute.String("messaging.operation.type", "process"),
			attribute.String("messaging.destination.name", topic),
			attribute.String("messaging.consumer.group.name", subscription),
			attribute.String("messaging.message.id", m.ID().String()),
			attribute.Int("messaging.pulsar.redelivery_count", int(m.RedeliveryCount())),
		))
}

func failSpan(span trace.Span, err error) {
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
}
