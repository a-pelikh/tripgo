package positions

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type scanMetrics struct {
	checks   metric.Int64Counter
	requests metric.Int64Counter
	rowsRead metric.Int64Histogram
}

func newScanMetrics(meter metric.Meter, queue *Queue) (scanMetrics, error) {
	var m scanMetrics
	var err error
	m.checks, err = meter.Int64Counter("tripgo.stale_checks")
	if err != nil {
		return m, fmt.Errorf("create stale checks counter: %w", err)
	}
	m.requests, err = meter.Int64Counter("tripgo.position_requests")
	if err != nil {
		return m, fmt.Errorf("create position requests counter: %w", err)
	}
	m.rowsRead, err = meter.Int64Histogram("tripgo.stale_checks.rows_read")
	if err != nil {
		return m, fmt.Errorf("create scan rows histogram: %w", err)
	}
	_, err = meter.Int64ObservableGauge("tripgo.position_requests.queue.size", metric.WithInt64Callback(func(_ context.Context, observer metric.Int64Observer) error {
		observer.Observe(int64(queue.Len()))
		return nil
	}))
	if err != nil {
		return m, fmt.Errorf("create position queue gauge: %w", err)
	}
	return m, nil
}

func (m scanMetrics) record(ctx context.Context, result string) {
	attrs := metric.WithAttributes(attribute.String("result", result))
	m.checks.Add(ctx, 1, attrs)
	if result == dropped {
		m.requests.Add(ctx, 1, attrs)
	}
}
