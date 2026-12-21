package tripevents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

const tripCompletedType = "trip.completed"

type client interface {
	Produce(context.Context, *kgo.Record) error
}

type Producer struct {
	client    client
	topic     string
	logger    *slog.Logger
	published metric.Int64Counter
	duration  metric.Float64Histogram
}

func New(client client, topic string, logger *slog.Logger, meter metric.Meter) (*Producer, error) {
	published, err := meter.Int64Counter("tripgo.events.published")
	if err != nil {
		return nil, fmt.Errorf("create published events counter: %w", err)
	}
	duration, err := meter.Float64Histogram("messaging.publish.duration",
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2),
	)
	if err != nil {
		return nil, fmt.Errorf("create publish duration histogram: %w", err)
	}
	return &Producer{
		client:    client,
		topic:     topic,
		logger:    logger.With("component", "trip_events", "topic", topic),
		published: published,
		duration:  duration,
	}, nil
}

// TripCompleted вызывается после коммита. Отмена запроса не должна прервать публикацию.
func (p *Producer) TripCompleted(ctx context.Context, trip *domainTrip.Trip) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	destination := attribute.String("messaging.destination.name", p.topic)
	ctx, span := otel.Tracer("tripgo/tripevents").Start(ctx, "publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(destination),
	)
	defer span.End()

	eventID := uuid.NewString()
	start := time.Now()
	err := p.publish(ctx, trip, eventID)
	p.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(destination))

	result := "success"
	if err != nil {
		result = "error"
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish trip completion")
		p.logger.ErrorContext(ctx, "failed to publish trip completion",
			"trip_id", uuid.UUID(trip.ID()).String(), "event_id", eventID, "error", err)
	}
	p.published.Add(ctx, 1, metric.WithAttributes(
		attribute.String("event_type", tripCompletedType),
		attribute.String("result", result),
	))
}

type tripCompletedEvent struct {
	EventID    string    `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     string    `json:"trip_id"`
	UserID     string    `json:"user_id"`
	DriverID   string    `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

func (p *Producer) publish(ctx context.Context, trip *domainTrip.Trip, eventID string) error {
	finished := trip.FinishedAt()
	if finished == nil {
		return errors.New("completed trip has no finish time")
	}
	event := tripCompletedEvent{
		EventID:    eventID,
		EventType:  tripCompletedType,
		TripID:     uuid.UUID(trip.ID()).String(),
		UserID:     uuid.UUID(trip.UserID()).String(),
		DriverID:   uuid.UUID(trip.DriverID()).String(),
		Price:      trip.Price(),
		StartedAt:  trip.StartedAt().UTC(),
		FinishedAt: finished.UTC(),
		OccurredAt: time.Now().UTC(),
	}
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode trip completion: %w", err)
	}

	headers := []kgo.RecordHeader{
		{Key: "event_type", Value: []byte(event.EventType)},
		{Key: "event_id", Value: []byte(event.EventID)},
		{Key: "content-type", Value: []byte("application/json")},
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	for key, value := range carrier {
		headers = append(headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	}
	return p.client.Produce(ctx, &kgo.Record{Topic: p.topic, Key: []byte(event.TripID), Value: body, Headers: headers})
}
