package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var ErrLimited = errors.New("push rate limit exceeded")

type Config struct {
	RPS   float64 `env:"PUSH_RATE_LIMIT_RPS" envDefault:"20"`
	Burst int     `env:"PUSH_RATE_LIMIT_BURST" envDefault:"40"`
}

func (cfg Config) Validate() error {
	if cfg.RPS <= 0 || math.IsNaN(cfg.RPS) || math.IsInf(cfg.RPS, 0) || cfg.Burst <= 0 {
		return errors.New("PUSH_RATE_LIMIT_RPS and PUSH_RATE_LIMIT_BURST must be finite and positive")
	}
	return nil
}

type Limiter struct {
	cfg       Config
	decisions metric.Int64Counter

	mu     sync.Mutex
	tokens float64
	last   time.Time
}

func New(cfg Config, meter metric.Meter) (*Limiter, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	decisions, err := meter.Int64Counter("tripgo.ratelimit.decisions")
	if err != nil {
		return nil, fmt.Errorf("create rate limit decisions counter: %w", err)
	}
	return &Limiter{cfg: cfg, decisions: decisions, tokens: float64(cfg.Burst), last: time.Now()}, nil
}

func (l *Limiter) Allow(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !l.take() {
		l.decisions.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "rejected")))
		return ErrLimited
	}
	l.decisions.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "allowed")))
	return nil
}

func (l *Limiter) take() bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	// Начисляем токены с последнего списания. Отказ не сбрасывает накопленную долю.
	now := time.Now()
	tokens := min(float64(l.cfg.Burst), l.tokens+now.Sub(l.last).Seconds()*l.cfg.RPS)
	if tokens < 1 {
		return false
	}
	l.tokens = tokens - 1
	l.last = now
	return true
}
