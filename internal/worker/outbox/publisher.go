package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/a-pelikh/tripgo/internal/domain/outbox"
	"github.com/a-pelikh/tripgo/internal/infra/retry"
)

type Config struct {
	PollInterval time.Duration `env:"OUTBOX_POLL_INTERVAL" envDefault:"1s"`
	BatchTimeout time.Duration `env:"OUTBOX_BATCH_TIMEOUT" envDefault:"2s"`
	BatchSize    int           `env:"OUTBOX_BATCH_SIZE" envDefault:"100"`
}

func (cfg Config) Validate() error {
	if cfg.PollInterval <= 0 || cfg.BatchSize <= 0 || cfg.BatchTimeout <= 0 {
		return errors.New("OUTBOX_POLL_INTERVAL, OUTBOX_BATCH_TIMEOUT and OUTBOX_BATCH_SIZE must be positive")
	}
	return nil
}

type Publisher struct {
	cfg      Config
	backoff  retry.Config
	tx       txManager
	repo     repository
	producer producer
	logger   *slog.Logger
	metrics  metrics
}

func New(cfg Config, backoff retry.Config, tx txManager, repo repository, sender producer, log *slog.Logger, meter metric.Meter) (*Publisher, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	p := &Publisher{cfg: cfg, backoff: backoff, tx: tx, repo: repo, producer: sender, logger: log.With("component", "outbox")}
	m, err := newMetrics(meter, repo, p.logger)
	if err != nil {
		return nil, err
	}
	p.metrics = m
	return p, nil
}

func (p *Publisher) Run(ctx, workCtx context.Context) {
	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := p.Poll(workCtx); err != nil {
				p.logger.ErrorContext(workCtx, "process outbox batch", "error", err)
			}
		}
	}
}

// Poll держит блокировки до фиксации результатов. У всех отправок пачки общий
// бюджет на сеть, чтобы недоступный брокер не занял соединение на весь срок повтора каждого события.
func (p *Publisher) Poll(ctx context.Context) error {
	var results []result
	err := p.tx.Do(ctx, func(txCtx context.Context) error {
		batch, err := p.repo.LockBatch(txCtx, p.cfg.BatchSize)
		if err != nil {
			return fmt.Errorf("select pending events: %w", err)
		}

		sendCtx, cancel := context.WithTimeout(txCtx, p.cfg.BatchTimeout)
		defer cancel()
		results = make([]result, 0, len(batch))
		for _, event := range batch {
			if sendCtx.Err() != nil {
				break
			}
			deliveryErr := p.producer.Publish(sendCtx, event)
			if err := p.saveResult(txCtx, event, deliveryErr); err != nil {
				return fmt.Errorf("update outbox event %s: %w", event.ID, err)
			}
			results = append(results, result{success: deliveryErr == nil, age: time.Since(event.CreatedAt)})
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, r := range results {
		p.metrics.record(ctx, r)
	}
	return nil
}

func (p *Publisher) saveResult(ctx context.Context, event outbox.Event, err error) error {
	if err == nil {
		return p.repo.MarkPublished(ctx, event.ID)
	}
	return p.repo.MarkFailed(ctx, event.ID, err.Error(), p.backoff.Delay(event.Attempts))
}
