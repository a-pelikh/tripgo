package tripevents_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/producer/tripevents"
)

const topic = "trip.events.v1"

type client struct {
	calls    int
	record   *kgo.Record
	deadline time.Time
	ctxErr   error
	err      error
}

func (c *client) Produce(ctx context.Context, record *kgo.Record) error {
	c.calls++
	c.record = record
	c.deadline, _ = ctx.Deadline()
	c.ctxErr = ctx.Err()
	return c.err
}

func newProducer(t *testing.T, broker *client) (*tripevents.Producer, *bytes.Buffer, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	producer, err := tripevents.New(broker, topic, logger, provider.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	return producer, &logs, reader
}

func completedTrip(t *testing.T) *domainTrip.Trip {
	t.Helper()
	start := time.Date(2026, 8, 24, 15, 0, 0, 0, time.FixedZone("MSK", 3*60*60))
	end := start.Add(18 * time.Minute)
	trip, err := domainTrip.New(domainTrip.ID(uuid.New()), domainTrip.UserID(uuid.New()), domainTrip.DriverID(uuid.New()),
		domainTrip.Coordinates{}, domainTrip.Coordinates{}, 1<<35, domainTrip.StatusCompleted, start, &end)
	if err != nil {
		t.Fatal(err)
	}
	return &trip
}

func TestTripCompleted(t *testing.T) {
	broker := &client{}
	producer, _, reader := newProducer(t, broker)
	trip := completedTrip(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	before := time.Now()
	producer.TripCompleted(ctx, trip)
	after := time.Now()
	if broker.ctxErr != nil || broker.deadline.Before(before.Add(2*time.Second)) || broker.deadline.After(after.Add(2*time.Second)) {
		t.Fatalf("publish context err = %v, deadline = %v", broker.ctxErr, broker.deadline)
	}
	record := broker.record
	if broker.calls != 1 || record.Topic != topic || string(record.Key) != uuid.UUID(trip.ID()).String() {
		t.Fatalf("calls = %d, record = %+v", broker.calls, record)
	}
	var event struct {
		EventID    uuid.UUID `json:"event_id"`
		EventType  string    `json:"event_type"`
		TripID     uuid.UUID `json:"trip_id"`
		UserID     uuid.UUID `json:"user_id"`
		DriverID   uuid.UUID `json:"driver_id"`
		Price      int64     `json:"price"`
		StartedAt  time.Time `json:"started_at"`
		FinishedAt time.Time `json:"finished_at"`
		OccurredAt time.Time `json:"occurred_at"`
	}
	if err := json.Unmarshal(record.Value, &event); err != nil {
		t.Fatal(err)
	}
	if event.EventID == uuid.Nil || event.EventType != "trip.completed" ||
		event.TripID != uuid.UUID(trip.ID()) || event.UserID != uuid.UUID(trip.UserID()) ||
		event.DriverID != uuid.UUID(trip.DriverID()) || event.Price != trip.Price() {
		t.Fatalf("unexpected event: %s", record.Value)
	}
	if event.StartedAt != trip.StartedAt().UTC() || event.FinishedAt != trip.FinishedAt().UTC() ||
		event.OccurredAt.Location() != time.UTC || event.OccurredAt.Before(before) || event.OccurredAt.After(after) {
		t.Errorf("unexpected event times: %s", record.Value)
	}
	headers := readHeaders(record)
	if headers["event_id"] != event.EventID.String() || headers["event_type"] != event.EventType || headers["content-type"] != "application/json" {
		t.Errorf("unexpected headers: %v", headers)
	}
	assertPublishMetrics(t, reader, "success")
}

func TestTripCompletedPublishError(t *testing.T) {
	broker := &client{err: errors.New("broker unavailable")}
	producer, logs, reader := newProducer(t, broker)
	trip := completedTrip(t)
	producer.TripCompleted(t.Context(), trip)
	if broker.calls != 1 || trip.Status() != domainTrip.StatusCompleted {
		t.Fatalf("calls = %d, status = %s", broker.calls, trip.Status())
	}
	for _, value := range []string{"level=ERROR", broker.err.Error(), uuid.UUID(trip.ID()).String(), readHeaders(broker.record)["event_id"]} {
		if !strings.Contains(logs.String(), value) {
			t.Errorf("expected %q in log %q", value, logs.String())
		}
	}
	assertPublishMetrics(t, reader, "error")
}

func TestTripCompletedTrace(t *testing.T) {
	previousTracer, previousPropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(previousTracer)
		otel.SetTextMapPropagator(previousPropagator)
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})

	broker := &client{}
	producer, _, _ := newProducer(t, broker)
	ctx, parent := provider.Tracer("test").Start(t.Context(), "finish")
	defer parent.End()
	producer.TripCompleted(ctx, completedTrip(t))
	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(spans))
	}
	span := spans[0]
	if span.Name() != "publish" || span.SpanKind() != trace.SpanKindProducer || span.Parent().SpanID() != parent.SpanContext().SpanID() {
		t.Fatalf("unexpected producer span: %v", span)
	}
	attrs := attribute.NewSet(span.Attributes()...)
	if dest, ok := attrs.Value("messaging.destination.name"); !ok || dest.AsString() != topic {
		t.Errorf("missing topic attribute: %v", attrs)
	}
	extracted := propagation.TraceContext{}.Extract(t.Context(), readHeaders(broker.record))
	got := trace.SpanContextFromContext(extracted)
	if got.TraceID() != parent.SpanContext().TraceID() || got.SpanID() != span.SpanContext().SpanID() {
		t.Errorf("propagated context = %v, want %v", got, span.SpanContext())
	}
}

func readHeaders(record *kgo.Record) propagation.MapCarrier {
	headers := propagation.MapCarrier{}
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	return headers
}

func assertPublishMetrics(t *testing.T, reader *sdkmetric.ManualReader, result string) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	metrics := make(map[string]metricdata.Metrics)
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			metrics[m.Name] = m
		}
	}
	labels := attribute.NewSet(attribute.String("result", result), attribute.String("event_type", "trip.completed"))
	published, ok := metrics["tripgo.events.published"].Data.(metricdata.Sum[int64])
	if !ok || len(published.DataPoints) != 1 {
		t.Fatalf("want one published event counter, got %v", published)
	}
	if count := published.DataPoints[0]; count.Value != 1 || !count.Attributes.Equals(&labels) {
		t.Errorf("want one published event with %v, got %v", labels, published)
	}

	destination := attribute.NewSet(attribute.String("messaging.destination.name", topic))
	duration := metrics["messaging.publish.duration"]
	histogram, ok := duration.Data.(metricdata.Histogram[float64])
	if !ok || duration.Unit != "s" || len(histogram.DataPoints) != 1 {
		t.Fatalf("want publish duration histogram in seconds, got %v", duration)
	}
	point := histogram.DataPoints[0]
	if point.Count != 1 || point.Sum <= 0 || !point.Attributes.Equals(&destination) {
		t.Errorf("want one publish duration with %v, got %v", destination, point)
	}
}
