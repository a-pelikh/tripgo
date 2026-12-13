package positions

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

//go:generate go run go.uber.org/mock/mockgen@v0.6.0 -source ${GOFILE} -destination worker_mocks_test.go -package ${GOPACKAGE}

type tripChecker interface {
	NeedsPosition(ctx context.Context, candidate domainTrip.StaleTrip) (bool, error)
}

type pushClient interface {
	RequestPosition(ctx context.Context, tripID domainTrip.ID, driverID domainTrip.DriverID) error
}

type Worker struct {
	queue    *Queue
	trips    tripChecker
	push     pushClient
	timeout  time.Duration
	logger   *slog.Logger
	requests metric.Int64Counter
	duration metric.Float64Histogram
}

func NewWorker(queue *Queue, trips tripChecker, push pushClient, timeout time.Duration, logger *slog.Logger, meter metric.Meter) (*Worker, error) {
	requests, err := meter.Int64Counter("tripgo.position_requests")
	if err != nil {
		return nil, fmt.Errorf("create position requests counter: %w", err)
	}
	duration, err := meter.Float64Histogram("tripgo.position_requests.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create push duration histogram: %w", err)
	}
	_, err = meter.Int64ObservableGauge("tripgo.position_requests.workers.active", metric.WithInt64Callback(func(_ context.Context, observer metric.Int64Observer) error {
		observer.Observe(int64(queue.activeWorkers()))
		return nil
	}))
	if err != nil {
		return nil, fmt.Errorf("create active workers gauge: %w", err)
	}
	return &Worker{queue: queue, trips: trips, push: push, timeout: timeout, logger: logger.With("component", "position_worker"), requests: requests, duration: duration}, nil
}

func (w *Worker) Run(ctx context.Context) {
	for {
		task, ok := w.queue.Take(ctx)
		if !ok {
			return
		}
		w.process(ctx, task)
	}
}

// CancelPending отменяет ожидающий запрос после сохранения координаты.
// Если задачу уже забрал воркер, её актуальность проверит NeedsPosition.
func (w *Worker) CancelPending(ctx context.Context, tripID domainTrip.ID) {
	if w.queue.cancelPending(tripID) {
		w.recordCancellation(ctx)
	}
}

func (w *Worker) process(ctx context.Context, task Task) {
	defer w.queue.Done(task.ID)
	ctx, cancel := context.WithTimeout(ctx, w.timeout)
	defer cancel()
	ctx, span := otel.Tracer("tripgo/positions").Start(ctx, "positions.process", trace.WithNewRoot(), trace.WithLinks(trace.Link{SpanContext: task.ScanSpan}))
	defer span.End()

	needed, err := w.trips.NeedsPosition(ctx, task.StaleTrip)
	if err != nil {
		w.recordError(ctx, task, err)
		return
	}
	if !needed {
		w.recordCancellation(ctx)
		return
	}

	start := time.Now()
	err = w.push.RequestPosition(ctx, task.ID, task.DriverID)
	duration := time.Since(start)
	result := "success"
	if err != nil {
		result = "error"
		w.recordError(ctx, task, err)
	} else {
		w.requests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	}
	w.duration.Record(ctx, duration.Seconds(), metric.WithAttributes(attribute.String("result", result)))
}

func (w *Worker) recordCancellation(ctx context.Context) {
	w.requests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "cancelled")))
}

func (w *Worker) recordError(ctx context.Context, task Task, err error) {
	span := trace.SpanFromContext(ctx)
	span.RecordError(err)
	span.SetStatus(codes.Error, "request position")
	w.requests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "error")))
	w.logger.ErrorContext(ctx, "failed to request position", "trip_id", uuid.UUID(task.ID).String(), "error", err)
}
