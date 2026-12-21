// Package retry выполняет ограниченное число попыток в пределах общего дедлайна.
package retry

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"time"
)

type Config struct {
	MaxAttempts int           `env:"PUSH_RETRY_MAX_ATTEMPTS" envDefault:"3"`
	Initial     time.Duration `env:"PUSH_BACKOFF_INITIAL" envDefault:"100ms"`
	Max         time.Duration `env:"PUSH_BACKOFF_MAX" envDefault:"2s"`
	Multiplier  float64       `env:"PUSH_BACKOFF_MULTIPLIER" envDefault:"2"`
	Jitter      float64       `env:"PUSH_BACKOFF_JITTER" envDefault:"0.2"`
}

func (cfg Config) Validate() error {
	if cfg.MaxAttempts < 1 || cfg.Initial <= 0 || cfg.Max < cfg.Initial {
		return errors.New("retry requires at least one attempt and 0 < initial <= max")
	}
	if !(cfg.Multiplier > 1 && cfg.Multiplier < math.Inf(1)) || !(cfg.Jitter > 0 && cfg.Jitter <= 1) {
		return errors.New("retry multiplier must be finite and > 1, jitter must be in (0, 1]")
	}
	return nil
}

// Delay нумерует повторы с нуля. Ограничиваем базу до jitter и итог после него,
// чтобы и на потолке паузы разных воркеров могли различаться.
func (cfg Config) Delay(attempt int) time.Duration {
	base := min(float64(cfg.Max), float64(cfg.Initial)*math.Pow(cfg.Multiplier, float64(attempt)))
	delay := base * (1 + cfg.Jitter*(2*rand.Float64()-1)) //nolint:gosec // случайность нужна только для разброса пауз
	if delay >= float64(cfg.Max) {
		return cfg.Max
	}
	return time.Duration(delay)
}

type transient struct {
	error
	after time.Duration
}

func (e transient) Unwrap() error { return e.error }

// Transient отмечает временную ошибку на стороне конкретного транспорта.
func Transient(err error) error { return transient{err, -1} }

// After задаёт паузу от сервера вместо локального backoff, в том числе нулевую.
func After(err error, delay time.Duration) error { return transient{err, delay} }

func (cfg Config) Do(ctx context.Context, attempt func(context.Context) error) error {
	for n := 0; ; n++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := attempt(ctx)
		var failure transient
		if !errors.As(err, &failure) {
			return err
		}
		if n+1 >= cfg.MaxAttempts || ctx.Err() != nil {
			return failure.error
		}
		delay := failure.after
		if delay < 0 {
			delay = cfg.Delay(n)
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
