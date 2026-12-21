package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type metrics struct {
	published metric.Int64Counter
	age       metric.Float64Histogram
}

type result struct {
	success bool
	age     time.Duration
}

func newMetrics(meter metric.Meter, repo repository, log *slog.Logger) (metrics, error) {
	var m metrics
	var err error
	m.published, err = meter.Int64Counter("tripgo.outbox.published")
	if err != nil {
		return m, fmt.Errorf("create outbox publish counter: %w", err)
	}
	m.age, err = meter.Float64Histogram("tripgo.outbox.age", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.1, 0.5, 1, 2, 5, 10, 30, 60, 300))
	if err != nil {
		return m, fmt.Errorf("create outbox age histogram: %w", err)
	}
	_, err = meter.Int64ObservableGauge("tripgo.outbox.pending", metric.WithInt64Callback(func(ctx context.Context, o metric.Int64Observer) error {
		count, err := repo.Pending(ctx)
		if err != nil {
			log.WarnContext(ctx, "count pending outbox events", "error", err)
			return nil
		}
		o.Observe(count)
		return nil
	}))
	return m, err
}

func (m metrics) record(ctx context.Context, r result) {
	label := "error"
	if r.success {
		label = "success"
		m.age.Record(ctx, max(0, r.age.Seconds()))
	}
	m.published.Add(ctx, 1, metric.WithAttributes(attribute.String("result", label)))
}
