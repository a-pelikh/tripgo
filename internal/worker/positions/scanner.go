package positions

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

type Config struct {
	Interval   time.Duration `env:"POSITION_CHECK_INTERVAL" envDefault:"30s"`
	StaleAfter time.Duration `env:"POSITION_STALE_AFTER" envDefault:"60s"`
	BatchSize  int           `env:"POSITION_SCAN_BATCH_SIZE" envDefault:"100"`
	QueueSize  int           `env:"POSITION_QUEUE_SIZE" envDefault:"100"`
}

func (cfg Config) Validate() error {
	if cfg.Interval <= 0 || cfg.StaleAfter <= 0 || cfg.BatchSize <= 0 || cfg.QueueSize <= 0 {
		return fmt.Errorf("scan interval, stale threshold, batch size and queue size must be positive")
	}
	return nil
}

//go:generate go run go.uber.org/mock/mockgen@v0.6.0 -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}

type repository interface {
	ListStale(ctx context.Context, tick time.Time, staleAfter time.Duration, after *domainTrip.StaleTrip, limit int) ([]domainTrip.StaleTrip, error)
}

type Scanner struct {
	cfg     Config
	repo    repository
	queue   *Queue
	logger  *slog.Logger
	metrics scanMetrics
}

func NewScanner(cfg Config, repo repository, queue *Queue, logger *slog.Logger, meter metric.Meter) (*Scanner, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	metrics, err := newScanMetrics(meter, queue)
	if err != nil {
		return nil, err
	}
	return &Scanner{cfg: cfg, repo: repo, queue: queue, logger: logger.With("component", "position_scanner"), metrics: metrics}, nil
}

func (s *Scanner) Run(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.Interval)
	defer ticker.Stop()
	s.runTicks(ctx, ticker.C)
}

func (s *Scanner) runTicks(ctx context.Context, ticks <-chan time.Time) {
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case tick := <-ticks:
			s.scan(ctx, tick)
		}
	}
}

func (s *Scanner) scan(ctx context.Context, tick time.Time) {
	ctx, span := otel.Tracer("tripgo/positions").Start(ctx, "positions.scan")
	defer span.End()
	rowsRead, err := s.scanBatches(ctx, tick)
	s.metrics.rowsRead.Record(ctx, int64(rowsRead))
	if err != nil && ctx.Err() == nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "list stale trips")
		s.logger.ErrorContext(ctx, "failed to scan stale trips", "error", err)
	}
}

func (s *Scanner) scanBatches(ctx context.Context, tick time.Time) (int, error) {
	var lastTrip *domainTrip.StaleTrip
	rowsRead := 0
	for ctx.Err() == nil {
		batch, err := s.repo.ListStale(ctx, tick, s.cfg.StaleAfter, lastTrip, s.cfg.BatchSize)
		if err != nil {
			return rowsRead, err
		}
		rowsRead += len(batch)
		for _, trip := range batch {
			if ctx.Err() != nil || !s.enqueue(ctx, trip) {
				return rowsRead, nil
			}
		}
		if len(batch) < s.cfg.BatchSize {
			break
		}
		lastTrip = &batch[len(batch)-1]
	}
	return rowsRead, nil
}

// enqueue возвращает false при первом вытеснении или отказе из-за полной очереди.
func (s *Scanner) enqueue(ctx context.Context, trip domainTrip.StaleTrip) bool {
	result, evicted := s.queue.enqueue(Task{StaleTrip: trip, ScanSpan: trace.SpanContextFromContext(ctx)})
	s.metrics.record(ctx, result)
	if evicted != nil {
		s.metrics.record(ctx, dropped)
		trip = evicted.StaleTrip
	} else if result != dropped {
		return true
	}
	s.logger.WarnContext(ctx, "trip dropped from full position queue", "trip_id", uuid.UUID(trip.ID).String())
	return false
}
