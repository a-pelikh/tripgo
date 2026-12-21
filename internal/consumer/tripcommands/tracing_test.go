package tripcommands_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/a-pelikh/tripgo/internal/domain/trip"
)

func TestConsumeContinuesRemoteTrace(t *testing.T) {
	previous, previousPropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTextMapPropagator(previousPropagator)
		otel.SetTracerProvider(previous)
		_ = provider.Shutdown(context.Background())
	})

	handler, uc, _ := newHandler(t, noop.Meter{})
	var received trace.SpanContext
	expectCreate(t, uc).DoAndReturn(func(ctx context.Context, _ uuid.UUID, _ trip.UserID, _ trip.DriverID, _, _ trip.Coordinates, _ int64) (bool, error) {
		received = trace.SpanContextFromContext(ctx)
		return false, nil
	})
	const (
		traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
		parent  = "00f067aa0ba902b7"
	)
	r := record(body, 1)
	r.Headers = append(r.Headers, kgo.RecordHeader{Key: "traceparent", Value: []byte("00-" + traceID + "-" + parent + "-01")})
	if err := handler.Handle(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want one consumer span", len(spans))
	}
	span := spans[0]
	if span.Name() != "consume" || span.SpanKind() != trace.SpanKindConsumer || !span.Parent().IsRemote() ||
		span.Parent().SpanID().String() != parent || received.TraceID().String() != traceID || received.SpanID() != span.SpanContext().SpanID() {
		t.Fatalf("remote context did not propagate to usecase: span %+v, received %+v", span, received)
	}
	attrs := attribute.NewSet(span.Attributes()...)
	if destination, _ := attrs.Value("messaging.destination.name"); destination.AsString() != topic {
		t.Errorf("span destination = %v, want %s", destination, topic)
	}
}
