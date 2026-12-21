package breaker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type Config struct {
	Failures    int           `env:"PUSH_BREAKER_FAILURES" envDefault:"5"`
	OpenTimeout time.Duration `env:"PUSH_BREAKER_OPEN_TIMEOUT" envDefault:"10s"`
	Successes   int           `env:"PUSH_BREAKER_SUCCESSES" envDefault:"2"`
}

func (cfg Config) Validate() error {
	if cfg.Failures <= 0 || cfg.OpenTimeout <= 0 || cfg.Successes <= 0 {
		return errors.New("PUSH_BREAKER_FAILURES, PUSH_BREAKER_OPEN_TIMEOUT and PUSH_BREAKER_SUCCESSES must be positive")
	}
	return nil
}

var ErrOpen = errors.New("circuit breaker is open")

type Outcome int

const (
	Ignored Outcome = iota
	Success
	Failure
)

const (
	closed   = "closed"
	open     = "open"
	halfOpen = "half-open"
)

type Breaker struct {
	cfg         Config
	transitions metric.Int64Counter

	mu         sync.Mutex
	state      string
	generation uint64
	openedAt   time.Time
	failures   int
	successes  int
	probes     int
}

func New(cfg Config, meter metric.Meter) (*Breaker, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	transitions, err := meter.Int64Counter("tripgo.breaker.transitions")
	if err != nil {
		return nil, fmt.Errorf("create breaker transitions counter: %w", err)
	}
	return &Breaker{cfg: cfg, transitions: transitions, state: closed}, nil
}

// Allow выдаёт разрешение на одну попытку. При отмене или отказе лимитера
// вызывающий код завершает попытку с Ignored, чтобы освободить место для пробы.
// Результат callback равен true, если цепь разомкнута и повторять вызов не нужно.
func (b *Breaker) Allow(ctx context.Context) (func(Outcome) bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state == open {
		if time.Since(b.openedAt) < b.cfg.OpenTimeout {
			return nil, ErrOpen
		}
		b.transition(ctx, halfOpen)
	}
	if b.state == halfOpen {
		if b.successes+b.probes >= b.cfg.Successes {
			return nil, ErrOpen
		}
		b.probes++
	}

	generation := b.generation
	done := false
	return func(result Outcome) bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		// Ответ на вызов из предыдущего состояния уже не показателен.
		if done || b.generation != generation {
			return b.state == open
		}
		done = true
		b.record(ctx, result)
		return b.state == open
	}, nil
}

func (b *Breaker) record(ctx context.Context, result Outcome) {
	if b.state == halfOpen {
		b.probes--
		switch result {
		case Failure:
			b.transition(ctx, open)
		case Success:
			b.successes++
			if b.successes == b.cfg.Successes {
				b.transition(ctx, closed)
			}
		}
		return
	}

	switch result {
	case Success:
		b.failures = 0
	case Failure:
		b.failures++
		if b.failures == b.cfg.Failures {
			b.transition(ctx, open)
		}
	}
}

func (b *Breaker) transition(ctx context.Context, to string) {
	b.transitions.Add(ctx, 1, metric.WithAttributes(attribute.String("from", b.state), attribute.String("to", to)))
	b.state = to
	b.generation++
	b.failures, b.successes, b.probes = 0, 0, 0
	if to == open {
		b.openedAt = time.Now()
	}
}
