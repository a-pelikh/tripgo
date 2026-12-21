package ratelimit_test

import (
	"context"
	"errors"
	"maps"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"

	"github.com/a-pelikh/tripgo/internal/infra/ratelimit"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestRefillAndBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter, err := ratelimit.New(ratelimit.Config{RPS: 10, Burst: 3}, noop.Meter{})
		if err != nil {
			t.Fatal(err)
		}
		check := func(want error) {
			t.Helper()
			if got := limiter.Allow(t.Context()); !errors.Is(got, want) {
				t.Fatalf("Allow() = %v, want %v", got, want)
			}
		}

		for range 3 {
			check(nil)
		}
		check(ratelimit.ErrLimited)
		for range 10 {
			<-time.After(99 * time.Millisecond)
			check(ratelimit.ErrLimited)
			<-time.After(time.Millisecond)
			check(nil)
		}
		<-time.After(time.Hour)
		for range 3 {
			check(nil)
		}
		check(ratelimit.ErrLimited)
	})
}

func TestConcurrentDecisions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := sdkmetric.NewManualReader()
		provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		t.Cleanup(func() {
			if err := provider.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		})
		const burst, calls = 7, 100
		limiter, err := ratelimit.New(ratelimit.Config{RPS: 10, Burst: burst}, provider.Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := limiter.Allow(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled request returned %v", err)
		}

		var allowed atomic.Int64
		var wg sync.WaitGroup
		for range calls {
			wg.Go(func() {
				if err := limiter.Allow(t.Context()); err == nil {
					allowed.Add(1)
				} else if !errors.Is(err, ratelimit.ErrLimited) {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if got := allowed.Load(); got != burst {
			t.Fatalf("allowed %d, want %d", got, burst)
		}
		var data metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &data); err != nil {
			t.Fatal(err)
		}
		got := make(map[string]int64)
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name == "tripgo.ratelimit.decisions" {
					for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
						result, _ := point.Attributes.Value("result")
						got[result.AsString()] = point.Value
					}
				}
			}
		}
		if want := map[string]int64{"allowed": burst, "rejected": calls - burst}; !maps.Equal(got, want) {
			t.Fatalf("decisions = %v, want %v", got, want)
		}
	})
}

func TestInvalidConfig(t *testing.T) {
	for _, cfg := range []ratelimit.Config{
		{RPS: 0, Burst: 1}, {RPS: math.NaN(), Burst: 1}, {RPS: math.Inf(1), Burst: 1}, {RPS: 1, Burst: 0},
	} {
		if _, err := ratelimit.New(cfg, noop.Meter{}); err == nil {
			t.Errorf("accepted invalid config %+v", cfg)
		}
	}
}
