package outbox_test

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/a-pelikh/tripgo/internal/domain/outbox"
	"github.com/a-pelikh/tripgo/internal/infra/retry"
	worker "github.com/a-pelikh/tripgo/internal/worker/outbox"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func publisher(t *testing.T, meter metric.Meter) (*worker.Publisher, *Mockrepository, *Mockproducer) {
	t.Helper()
	ctrl := gomock.NewController(t)
	tx := NewMocktxManager(ctrl)
	repo := NewMockrepository(ctrl)
	sender := NewMockproducer(ctrl)
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		return fn(ctx)
	})
	cfg := worker.Config{PollInterval: time.Second, BatchSize: 2, BatchTimeout: 2 * time.Second}
	backoff := retry.Config{Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2}
	p, err := worker.New(cfg, backoff, tx, repo, sender, slog.New(slog.DiscardHandler), meter)
	if err != nil {
		t.Fatal(err)
	}
	return p, repo, sender
}

func TestPeriodicPublish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := sdkmetric.NewManualReader()
		provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		t.Cleanup(func() {
			if err := provider.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		})
		p, repo, broker := publisher(t, provider.Meter("test"))
		a := outbox.Event{ID: uuid.New(), CreatedAt: time.Now(), Attempts: 2}
		b := outbox.Event{ID: uuid.New(), CreatedAt: time.Now().Add(-2 * time.Second)}
		offline := errors.New("broker unavailable")
		gomock.InOrder(
			repo.EXPECT().LockBatch(t.Context(), 2).Return([]outbox.Event{a, b}, nil),
			broker.EXPECT().Publish(gomock.Any(), a).Return(offline),
			repo.EXPECT().MarkFailed(t.Context(), a.ID, offline.Error(), 400*time.Millisecond),
			broker.EXPECT().Publish(gomock.Any(), b).Return(nil),
			repo.EXPECT().MarkPublished(t.Context(), b.ID),
		)
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		go p.Run(ctx, t.Context())
		<-time.After(time.Second)
		synctest.Wait()
		stop()
		synctest.Wait()
		repo.EXPECT().Pending(gomock.Any()).Return(int64(1), nil)
		assertMetrics(t, reader)
	})
}

func assertMetrics(t *testing.T, reader *sdkmetric.ManualReader) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	published := make(map[string]int64)
	var age float64
	var pending int64
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "tripgo.outbox.pending":
				pending = m.Data.(metricdata.Gauge[int64]).DataPoints[0].Value
			case "tripgo.outbox.age":
				age = m.Data.(metricdata.Histogram[float64]).DataPoints[0].Sum
			case "tripgo.outbox.published":
				for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
					label, _ := point.Attributes.Value("result")
					published[label.AsString()] = point.Value
				}
			}
		}
	}
	if !maps.Equal(published, map[string]int64{"success": 1, "error": 1}) || age != 3 || pending != 1 {
		t.Fatalf("published %v, age %v, pending %d", published, age, pending)
	}
}

func TestBatchDeadlineLeavesUnsentEventsPending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, repo, broker := publisher(t, noop.Meter{})
		first, second := outbox.Event{ID: uuid.New()}, outbox.Event{ID: uuid.New()}
		repo.EXPECT().LockBatch(t.Context(), 2).Return([]outbox.Event{first, second}, nil)
		broker.EXPECT().Publish(gomock.Any(), first).DoAndReturn(func(ctx context.Context, _ outbox.Event) error {
			<-ctx.Done()
			return ctx.Err()
		})
		repo.EXPECT().MarkFailed(t.Context(), first.ID, context.DeadlineExceeded.Error(), 100*time.Millisecond)
		start := time.Now()
		if err := p.Poll(t.Context()); err != nil || time.Since(start) != 2*time.Second {
			t.Fatalf("Poll took %v, error = %v", time.Since(start), err)
		}
	})
}

func TestFailedUpdateAbortsBatch(t *testing.T) {
	p, repo, broker := publisher(t, noop.Meter{})
	event := outbox.Event{ID: uuid.New()}
	dbErr := errors.New("update failed")
	repo.EXPECT().LockBatch(t.Context(), 2).Return([]outbox.Event{event}, nil)
	broker.EXPECT().Publish(gomock.Any(), event).Return(nil)
	repo.EXPECT().MarkPublished(t.Context(), event.ID).Return(dbErr)
	if err := p.Poll(t.Context()); !errors.Is(err, dbErr) {
		t.Fatalf("Poll error = %v, want %v", err, dbErr)
	}
}
