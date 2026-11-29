package positions

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/mock/gomock"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

func scannerForTest(t *testing.T, capacity int) (*Scanner, *Mockrepository) {
	t.Helper()
	repo := NewMockrepository(gomock.NewController(t))
	q := NewQueue(capacity)
	cfg := Config{Interval: time.Second, StaleAfter: time.Minute, BatchSize: 100, QueueSize: capacity}
	scan, err := NewScanner(cfg, repo, q, slog.New(slog.NewTextHandler(io.Discard, nil)), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	return scan, repo
}

func TestScanPages(t *testing.T) {
	tick := time.Now()
	all := make([]domainTrip.StaleTrip, 250)
	for i := range all {
		all[i] = task(i+1, tick.Add(-time.Hour)).StaleTrip
	}
	for _, tc := range []struct {
		name           string
		capacity, want int
	}{
		{"three batches", 300, 250}, {"full during first batch", 50, 50},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, repo := scannerForTest(t, tc.capacity)
			first := repo.EXPECT().ListStale(gomock.Any(), tick, time.Minute, nil, 100).Return(all[:100], nil)
			if tc.want == 250 {
				second := repo.EXPECT().ListStale(gomock.Any(), tick, time.Minute, &all[99], 100).Return(all[100:200], nil).After(first)
				repo.EXPECT().ListStale(gomock.Any(), tick, time.Minute, &all[199], 100).Return(all[200:], nil).After(second)
			}
			s.scan(context.Background(), tick)
			if s.queue.Len() != tc.want {
				t.Fatalf("queue length = %d, want %d", s.queue.Len(), tc.want)
			}
			for i := 0; i < tc.want; i++ {
				item, _ := s.queue.Take(context.Background())
				if item.ID != all[i].ID {
					t.Fatalf("item %d has wrong ID", i)
				}
			}
		})
	}
}

func TestSecondScanSkipsDuplicateAndAddsNextTrip(t *testing.T) {
	s, repo := scannerForTest(t, 3)
	tick := time.Now()
	first := task(1, tick.Add(-time.Hour)).StaleTrip
	second := task(2, tick.Add(-time.Minute)).StaleTrip
	repo.EXPECT().ListStale(gomock.Any(), tick, time.Minute, nil, 100).Return([]domainTrip.StaleTrip{first}, nil)
	s.scan(context.Background(), tick)

	nextTick := tick.Add(time.Second)
	repo.EXPECT().ListStale(gomock.Any(), nextTick, time.Minute, nil, 100).Return([]domainTrip.StaleTrip{first, second}, nil)
	s.scan(context.Background(), nextTick)

	s.queue.Close()
	for _, want := range []domainTrip.ID{first.ID, second.ID} {
		got, ok := s.queue.Take(context.Background())
		if !ok || got.ID != want {
			t.Fatalf("got %v, want %v", got.ID, want)
		}
	}
	if s.queue.Len() != 0 {
		t.Fatal("duplicate remained in queue")
	}
}

func TestScannerTicksAndStop(t *testing.T) {
	s, repo := scannerForTest(t, 10)
	ticks := make(chan time.Time, 2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	firstTick := time.Now()
	secondTick := firstTick.Add(time.Second)
	item := task(1, firstTick.Add(-time.Hour)).StaleTrip
	first := repo.EXPECT().ListStale(gomock.Any(), firstTick, time.Minute, nil, 100).Return([]domainTrip.StaleTrip{item}, nil)
	started := make(chan struct{})
	repo.EXPECT().ListStale(gomock.Any(), secondTick, time.Minute, nil, 100).After(first).DoAndReturn(
		func(ctx context.Context, _ time.Time, _ time.Duration, _ *domainTrip.StaleTrip, _ int) ([]domainTrip.StaleTrip, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	)
	done := make(chan struct{})
	go func() { defer close(done); s.runTicks(ctx, ticks) }()
	ticks <- firstTick
	ticks <- secondTick
	<-started
	cancel()
	<-done
	if s.queue.Len() != 1 {
		t.Fatal("first tick should enqueue one task")
	}
}
