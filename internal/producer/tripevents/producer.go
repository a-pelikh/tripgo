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

	"github.com/a-pelikh/tripgo/internal/domain/outbox"
	"github.com/a-pelikh/tripgo/internal/domain/trip"
)

const tripCompletedType = "trip.completed"

//go:generate go run go.uber.org/mock/mockgen@v0.6.0 -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test

type client interface {
	Produce(context.Context, *kgo.Record) error
}

type Producer struct {
	client    client
	topic     string
	timeout   time.Duration
	logger    *slog.Logger
	published metric.Int64Counter
	duration  metric.Float64Histogram
}

func New(client client, topic string, timeout time.Duration, logger *slog.Logger, meter metric.Meter) (*Producer, error) {
	if timeout <= 0 {
		return nil, errors.New("publish timeout must be positive")
	}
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
		timeout:   timeout,
		logger:    logger.With("component", "trip_events", "topic", topic),
		published: published,
		duration:  duration,
	}, nil
}

// Publish продолжает трассу завершения поездки с дедлайном фонового воркера.
func (p *Producer) Publish(ctx context.Context, event outbox.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	ctx = otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(event.TraceContext))
	destination := attribute.String("messaging.destination.name", p.topic)
	ctx, span := otel.Tracer("tripgo/tripevents").Start(ctx, "publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(destination),
	)
	defer span.End()

	start := time.Now()
	err := p.client.Produce(ctx, p.record(ctx, event))
	p.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(destination))

	result := "success"
	if err != nil {
		result = "error"
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish trip completion")
		p.logger.WarnContext(ctx, "failed to publish trip completion",
			"trip_id", uuid.UUID(event.TripID).String(), "event_id", event.ID.String(), "error", err)
		err = fmt.Errorf("publish trip completion: %w", err)
	}
	p.published.Add(ctx, 1, metric.WithAttributes(
		attribute.String("event_type", event.Type),
		attribute.String("result", result),
	))
	return err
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

// NewCompletion формирует событие один раз, до записи в outbox.
func NewCompletion(ctx context.Context, t trip.Trip) (outbox.Event, error) {
	finished := t.FinishedAt()
	if finished == nil {
		return outbox.Event{}, errors.New("completed trip has no finish time")
	}
	id := uuid.New()
	event := tripCompletedEvent{
		EventID:    id.String(),
		EventType:  tripCompletedType,
		TripID:     uuid.UUID(t.ID()).String(),
		UserID:     uuid.UUID(t.UserID()).String(),
		DriverID:   uuid.UUID(t.DriverID()).String(),
		Price:      t.Price(),
		StartedAt:  t.StartedAt().UTC(),
		FinishedAt: finished.UTC(),
		OccurredAt: time.Now().UTC(),
	}
	body, err := json.Marshal(event)
	if err != nil {
		return outbox.Event{}, fmt.Errorf("encode trip completion: %w", err)
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return outbox.Event{
		ID:           id,
		TripID:       t.ID(),
		Type:         event.EventType,
		Payload:      body,
		TraceContext: carrier,
	}, nil
}

func (p *Producer) record(ctx context.Context, event outbox.Event) *kgo.Record {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	headers := make([]kgo.RecordHeader, 0, 3+len(carrier))
	headers = append(headers,
		kgo.RecordHeader{Key: "event_type", Value: []byte(event.Type)},
		kgo.RecordHeader{Key: "event_id", Value: []byte(event.ID.String())},
		kgo.RecordHeader{Key: "content-type", Value: []byte("application/json")},
	)
	for key, value := range carrier {
		headers = append(headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	}
	return &kgo.Record{
		Topic:   p.topic,
		Key:     []byte(uuid.UUID(event.TripID).String()),
		Value:   event.Payload,
		Headers: headers,
	}
}
