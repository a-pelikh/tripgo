package retry_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"

	"github.com/a-pelikh/tripgo/internal/infra/retry"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestBackoff(t *testing.T) {
	cfg := retry.Config{Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2}
	for n, ms := range []int{100, 200, 400, 800, 1000, 1000} {
		if got := cfg.Delay(n); got != time.Duration(ms)*time.Millisecond {
			t.Fatalf("attempt %d: got %v, want %dms", n, got, ms)
		}
	}
	cfg.Jitter = 0.2
	for range 100 {
		for n, bounds := range map[int][2]int{0: {80, 120}, 1: {160, 240}, 3: {640, 960}, 10000: {800, 1000}} {
			got := cfg.Delay(n)
			if got < time.Duration(bounds[0])*time.Millisecond || got > time.Duration(bounds[1])*time.Millisecond {
				t.Fatalf("attempt %d: delay %v outside %v ms", n, got, bounds)
			}
		}
	}
}

func TestAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := retry.Config{MaxAttempts: 4, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2}
		fail := errors.New("temporary")
		start := time.Now()
		var calls []time.Duration
		err := cfg.Do(t.Context(), func(context.Context) error {
			calls = append(calls, time.Since(start))
			switch len(calls) {
			case 2:
				return retry.After(fail, 3*time.Second)
			case 3:
				return retry.After(fail, 0)
			default:
				return retry.Transient(fail)
			}
		})
		want := []time.Duration{0, 100 * time.Millisecond, 3100 * time.Millisecond, 3100 * time.Millisecond}
		if !errors.Is(err, fail) || !slices.Equal(calls, want) {
			t.Fatalf("calls %v, err %v", calls, err)
		}
	})
}

func TestPermanentError(t *testing.T) {
	cfg := retry.Config{MaxAttempts: 3}
	invalid := errors.New("invalid argument")
	calls := 0
	err := cfg.Do(t.Context(), func(context.Context) error {
		calls++
		return invalid
	})
	if calls != 1 || !errors.Is(err, invalid) {
		t.Fatalf("calls %d, err %v", calls, err)
	}
}

func TestCancelDuringBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := retry.Config{MaxAttempts: 3, Initial: time.Hour, Max: time.Hour, Multiplier: 2}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		time.AfterFunc(time.Second, cancel)
		start := time.Now()
		calls := 0
		err := cfg.Do(ctx, func(context.Context) error {
			calls++
			return retry.Transient(errors.New("unavailable"))
		})
		if !errors.Is(err, context.Canceled) || time.Since(start) != time.Second || calls != 1 {
			t.Fatalf("calls %d, elapsed %v, err %v", calls, time.Since(start), err)
		}
	})
}

func TestValidate(t *testing.T) {
	valid := retry.Config{MaxAttempts: 3, Initial: time.Second, Max: time.Minute, Multiplier: 2, Jitter: 0.2}
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*retry.Config){
		func(c *retry.Config) { c.MaxAttempts = 0 },
		func(c *retry.Config) { c.Initial = 0 },
		func(c *retry.Config) { c.Max = time.Millisecond },
		func(c *retry.Config) { c.Multiplier = 1 },
		func(c *retry.Config) { c.Multiplier = math.Inf(1) },
		func(c *retry.Config) { c.Jitter = math.NaN() },
		func(c *retry.Config) { c.Jitter = 0 },
		func(c *retry.Config) { c.Jitter = 1.1 },
	} {
		cfg := valid
		change(&cfg)
		if cfg.Validate() == nil {
			t.Errorf("accepted invalid config: %+v", cfg)
		}
	}
}
