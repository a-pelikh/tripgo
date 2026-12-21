package tripevents_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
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
	"go.uber.org/mock/gomock"

	"github.com/a-pelikh/tripgo/internal/domain/outbox"
	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/producer/tripevents"
)

const (
	topic          = "trip.events.v1"
	publishTimeout = 3 * time.Second
)

func expectRecord(broker *Mockclient, err error) *kgo.Record {
	var record kgo.Record
	broker.EXPECT().Produce(gomock.Any(), gomock.Any()).Do(func(_ context.Context, r *kgo.Record) {
		record = *r
	}).Return(err)
	return &record
}

func newProducer(t *testing.T, broker *Mockclient) (*tripevents.Producer, *bytes.Buffer, *sdkmetric.ManualReader) {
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
	producer, err := tripevents.New(broker, topic, publishTimeout, logger, provider.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	return producer, &logs, reader
}

func completedTrip(t *testing.T) domainTrip.Trip {
	t.Helper()
	start := time.Date(2026, 8, 24, 15, 0, 0, 0, time.FixedZone("MSK", 3*60*60))
	end := start.Add(18 * time.Minute)
	trip, err := domainTrip.New(domainTrip.ID(uuid.New()), domainTrip.UserID(uuid.New()), domainTrip.DriverID(uuid.New()),
		domainTrip.Coordinates{}, domainTrip.Coordinates{}, 1<<35, domainTrip.StatusCompleted, start, &end)
	if err != nil {
		t.Fatal(err)
	}
	return trip
}

func completion(t *testing.T, ctx context.Context, trip domainTrip.Trip) outbox.Event {
	t.Helper()
	event, err := tripevents.NewCompletion(ctx, trip)
	if err != nil {
		t.Fatal(err)
	}
	return event
}

func TestNewCompletion(t *testing.T) {
	trip := completedTrip(t)
	before := time.Now()
	stored := completion(t, t.Context(), trip)
	after := time.Now()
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
	if err := json.Unmarshal(stored.Payload, &event); err != nil {
		t.Fatal(err)
	}
	if stored.ID != event.EventID || stored.TripID != trip.ID() || stored.Type != event.EventType {
		t.Fatalf("outbox metadata does not match the event: %+v", stored)
	}
	if event.EventID == uuid.Nil || event.EventType != "trip.completed" ||
		event.TripID != uuid.UUID(trip.ID()) || event.UserID != uuid.UUID(trip.UserID()) ||
		event.DriverID != uuid.UUID(trip.DriverID()) || event.Price != trip.Price() {
		t.Fatalf("unexpected event: %s", stored.Payload)
	}
	if event.StartedAt != trip.StartedAt().UTC() || event.FinishedAt != trip.FinishedAt().UTC() ||
		event.OccurredAt.Location() != time.UTC || event.OccurredAt.Before(before) || event.OccurredAt.After(after) {
		t.Errorf("unexpected event times: %s", stored.Payload)
	}
}

func TestNewCompletionRequiresFinishedTrip(t *testing.T) {
	trip, err := domainTrip.New(domainTrip.ID(uuid.New()), domainTrip.UserID(uuid.New()), domainTrip.DriverID(uuid.New()),
		domainTrip.Coordinates{}, domainTrip.Coordinates{}, 100, domainTrip.StatusActive, time.Now(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tripevents.NewCompletion(t.Context(), trip); err == nil {
		t.Fatal("created a completion event for an active trip")
	}
}

func TestPublish(t *testing.T) {
	broker := NewMockclient(gomock.NewController(t))
	record := expectRecord(broker, nil)
	producer, _, reader := newProducer(t, broker)
	event := completion(t, t.Context(), completedTrip(t))
	if err := producer.Publish(t.Context(), event); err != nil {
		t.Fatal(err)
	}
	if record.Topic != topic || string(record.Key) != uuid.UUID(event.TripID).String() || !bytes.Equal(record.Value, event.Payload) {
		t.Fatalf("record = %+v", record)
	}
	headers := readHeaders(record)
	if headers["event_id"] != event.ID.String() || headers["event_type"] != event.Type || headers["content-type"] != "application/json" {
		t.Errorf("unexpected headers: %v", headers)
	}
	assertPublishMetrics(t, reader, "success")
}

func TestPublishAfterBrokerRecovery(t *testing.T) {
	broker := NewMockclient(gomock.NewController(t))
	unavailable := errors.New("broker unavailable")
	first := expectRecord(broker, unavailable)
	producer, logs, reader := newProducer(t, broker)
	event := completion(t, t.Context(), completedTrip(t))
	if err := producer.Publish(t.Context(), event); !errors.Is(err, unavailable) {
		t.Fatalf("Publish error = %v, want %v", err, unavailable)
	}
	for _, value := range []string{"level=WARN", unavailable.Error(), uuid.UUID(event.TripID).String(), event.ID.String()} {
		if !strings.Contains(logs.String(), value) {
			t.Errorf("expected %q in log %q", value, logs.String())
		}
	}
	assertPublishMetrics(t, reader, "error")
	broker.EXPECT().Produce(gomock.Any(), first).Return(nil)
	if err := producer.Publish(t.Context(), event); err != nil {
		t.Fatal(err)
	}
}

func TestPublishRespectsWorkerContextAndTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		broker := NewMockclient(gomock.NewController(t))
		producer, _, _ := newProducer(t, broker)
		event := completion(t, t.Context(), completedTrip(t))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := producer.Publish(ctx, event); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled Publish error = %v", err)
		}
		broker.EXPECT().Produce(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ *kgo.Record) error {
			<-ctx.Done()
			return ctx.Err()
		}).Times(2)
		for _, budget := range []time.Duration{time.Second, time.Minute} {
			ctx, cancel := context.WithTimeout(t.Context(), budget)
			start := time.Now()
			err := producer.Publish(ctx, event)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != min(budget, publishTimeout) {
				t.Errorf("budget = %v, elapsed = %v, Publish error = %v", budget, time.Since(start), err)
			}
		}
	})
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

	broker := NewMockclient(gomock.NewController(t))
	record := expectRecord(broker, nil)
	producer, _, _ := newProducer(t, broker)
	ctx, parent := provider.Tracer("test").Start(t.Context(), "finish")
	defer parent.End()
	event := completion(t, ctx, completedTrip(t))
	if err := producer.Publish(t.Context(), event); err != nil {
		t.Fatal(err)
	}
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
	extracted := propagation.TraceContext{}.Extract(t.Context(), readHeaders(record))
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
