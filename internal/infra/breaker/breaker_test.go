package breaker_test

import (
	"errors"
	"maps"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"

	"github.com/a-pelikh/tripgo/internal/infra/breaker"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestInvalidConfig(t *testing.T) {
	for _, cfg := range []breaker.Config{
		{Failures: 0, OpenTimeout: time.Second, Successes: 1},
		{Failures: 1, OpenTimeout: -time.Second, Successes: 1},
		{Failures: 1, OpenTimeout: time.Second, Successes: 0},
	} {
		if _, err := breaker.New(cfg, noop.NewMeterProvider().Meter("test")); err == nil {
			t.Errorf("accepted invalid config %+v", cfg)
		}
	}
}

func allow(t *testing.T, b *breaker.Breaker) func(breaker.Outcome) bool {
	t.Helper()
	done, err := b.Allow(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return done
}

func assertOpen(t *testing.T, b *breaker.Breaker) {
	t.Helper()
	if done, err := b.Allow(t.Context()); done != nil || !errors.Is(err, breaker.ErrOpen) {
		t.Fatalf("Allow error = %v, want ErrOpen and no callback", err)
	}
}

func TestRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := sdkmetric.NewManualReader()
		provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		defer func() {
			if err := provider.Shutdown(t.Context()); err != nil {
				t.Error(err)
			}
		}()
		cfg := breaker.Config{Failures: 2, OpenTimeout: time.Second, Successes: 2}
		b, err := breaker.New(cfg, provider.Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		allow(t, b)(breaker.Failure)
		allow(t, b)(breaker.Success)
		allow(t, b)(breaker.Failure)
		allow(t, b)(breaker.Ignored)
		allow(t, b)(breaker.Failure)
		<-time.After(cfg.OpenTimeout - time.Nanosecond)
		assertOpen(t, b)
		<-time.After(time.Nanosecond)

		probe := allow(t, b)
		allow(t, b)(breaker.Ignored)
		allow(t, b)(breaker.Success)
		assertOpen(t, b)
		probe(breaker.Success)
		allow(t, b)(breaker.Failure)
		allow(t, b)(breaker.Success)

		var data metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &data); err != nil {
			t.Fatal(err)
		}
		got := make(map[string]int64)
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name != "tripgo.breaker.transitions" {
					continue
				}
				for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
					from, _ := point.Attributes.Value("from")
					to, _ := point.Attributes.Value("to")
					got[from.AsString()+"->"+to.AsString()] += point.Value
				}
			}
		}
		want := map[string]int64{"closed->open": 1, "open->half-open": 1, "half-open->closed": 1}
		if !maps.Equal(got, want) {
			t.Fatalf("transitions = %v, want %v", got, want)
		}
	})
}

func TestFailedProbeRestartsTimeoutAndIgnoresLateResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := breaker.Config{Failures: 1, OpenTimeout: time.Minute, Successes: 2}
		b, err := breaker.New(cfg, noop.NewMeterProvider().Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		old := allow(t, b)
		allow(t, b)(breaker.Failure)
		<-time.After(cfg.OpenTimeout)
		lateProbe := allow(t, b)
		allow(t, b)(breaker.Failure)
		<-time.After(cfg.OpenTimeout / 2)
		assertOpen(t, b)
		<-time.After(cfg.OpenTimeout / 2)
		probe := allow(t, b)
		lateProbe(breaker.Failure)
		allow(t, b)(breaker.Success)
		probe(breaker.Success)
		old(breaker.Failure)
		allow(t, b)(breaker.Success)
	})
}

func TestConcurrentProbeLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := breaker.Config{Failures: 1, OpenTimeout: time.Second, Successes: 3}
		b, err := breaker.New(cfg, noop.NewMeterProvider().Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		allow(t, b)(breaker.Failure)
		<-time.After(cfg.OpenTimeout)

		var wg sync.WaitGroup
		probes := make(chan func(breaker.Outcome) bool, 100)
		for range cap(probes) {
			wg.Go(func() {
				done, err := b.Allow(t.Context())
				if err == nil {
					probes <- done
				} else if !errors.Is(err, breaker.ErrOpen) {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		close(probes)
		if len(probes) != cfg.Successes {
			t.Fatalf("allowed %d probes, want %d", len(probes), cfg.Successes)
		}
		for done := range probes {
			wg.Go(func() { done(breaker.Success) })
		}
		wg.Wait()
		allow(t, b)(breaker.Success)
	})
}
