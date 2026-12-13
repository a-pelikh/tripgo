package positions

import (
	"context"
	"log/slog"
	"maps"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/mock/gomock"
)

func TestPositionResultCounters(t *testing.T) {
	ctx := t.Context()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	meter := provider.Meter("test")
	log := slog.New(slog.DiscardHandler)
	ctrl := gomock.NewController(t)
	trips, push := NewMocktripChecker(ctrl), NewMockpushClient(ctrl)
	cfg := Config{Interval: time.Second, StaleAfter: time.Minute, BatchSize: 10, QueueSize: 1}
	queue := NewQueue(cfg.QueueSize)
	scanner, err := NewScanner(cfg, NewMockrepository(ctrl), queue, log, meter)
	if err != nil {
		t.Fatal(err)
	}
	worker, err := NewWorker(queue, trips, push, time.Second, log, meter)
	if err != nil {
		t.Fatal(err)
	}

	at := time.Now()
	busy := task(1, at)
	pending := task(2, at.Add(-time.Minute))
	next := task(3, at.Add(time.Minute))
	if !scanner.enqueue(ctx, busy.StaleTrip) || queue.Len() != 1 {
		t.Fatal("first task was not queued")
	}
	taken, ok := queue.Take(ctx)
	if !ok || taken.ID != busy.ID {
		t.Fatal("worker did not take the first task")
	}

	// Пока воркер занят, очередь вмещает только одну ожидающую задачу.
	scanner.enqueue(ctx, next.StaleTrip)
	scanner.enqueue(ctx, pending.StaleTrip) // вытеснение
	scanner.enqueue(ctx, pending.StaleTrip) // дубликат
	scanner.enqueue(ctx, next.StaleTrip)    // отказ
	checks := map[string]int64{"queued": 3, "duplicate": 1, "dropped": 2}
	worker.CancelPending(ctx, busy.ID)
	assertResultCounters(t, reader, checks, nil)
	worker.CancelPending(ctx, pending.ID)
	worker.CancelPending(ctx, pending.ID)
	assertResultCounters(t, reader, checks, map[string]int64{"cancelled": 1})

	// Свободное место доступно до завершения первой задачи.
	if !scanner.enqueue(ctx, next.StaleTrip) {
		t.Fatal("cancelled task still occupies the only queue slot")
	}
	trips.EXPECT().NeedsPosition(gomock.Any(), busy.StaleTrip).Return(false, nil)
	worker.process(ctx, taken)
	trips.EXPECT().NeedsPosition(gomock.Any(), next.StaleTrip).Return(true, nil)
	push.EXPECT().RequestPosition(gomock.Any(), next.ID, next.DriverID).Return(nil)
	queue.Close()
	worker.Run(ctx)
	assertResultCounters(t, reader,
		map[string]int64{"queued": 4, "duplicate": 1, "dropped": 2},
		map[string]int64{"cancelled": 2, "success": 1},
	)
}

func assertResultCounters(t *testing.T, reader *sdkmetric.ManualReader, checks, requests map[string]int64) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	got := map[string]map[string]int64{
		"tripgo.stale_checks":      {},
		"tripgo.position_requests": {},
	}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			results, ok := got[m.Name]
			if !ok {
				continue
			}
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				result, _ := point.Attributes.Value("result")
				results[result.AsString()] += point.Value
			}
		}
	}
	if !maps.Equal(got["tripgo.stale_checks"], checks) || !maps.Equal(got["tripgo.position_requests"], requests) {
		t.Fatalf("counters = %v, want stale_checks = %v, position_requests = %v", got, checks, requests)
	}
}
