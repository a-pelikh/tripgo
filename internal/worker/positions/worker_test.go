package positions

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/mock/gomock"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

func workerForTest(t *testing.T) (*Worker, *MocktripChecker, *MockpushClient) {
	t.Helper()
	ctrl := gomock.NewController(t)
	trips, push := NewMocktripChecker(ctrl), NewMockpushClient(ctrl)
	w, err := NewWorker(NewQueue(10), trips, push, time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	return w, trips, push
}

func TestWorkerSkipsUpdatedTripAndContinuesAfterErrors(t *testing.T) {
	w, trips, push := workerForTest(t)
	at := time.Now()
	for i := 1; i <= 4; i++ {
		item := task(i, at)
		w.queue.enqueue(item)
		check := trips.EXPECT().NeedsPosition(gomock.Any(), item.StaleTrip)
		switch i {
		case 1:
			check.Return(false, nil)
		case 2:
			check.Return(false, errors.New("database unavailable"))
		case 3:
			check.Return(true, nil)
			push.EXPECT().RequestPosition(gomock.Any(), item.ID, item.DriverID).Return(errors.New("push unavailable"))
		case 4:
			check.Return(true, nil)
			push.EXPECT().RequestPosition(gomock.Any(), item.ID, item.DriverID).Return(nil)
		}
	}
	w.queue.Close()
	w.Run(context.Background())
	if w.queue.activeWorkers() != 0 {
		t.Fatal("unfinished tasks")
	}
}

func TestFourWorkersDrainQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, trips, push := workerForTest(t)
		for i := 1; i <= 9; i++ {
			w.queue.enqueue(task(i, time.Now()))
		}
		release := make(chan struct{})
		trips.EXPECT().NeedsPosition(gomock.Any(), gomock.Any()).Return(true, nil).Times(9)
		push.EXPECT().RequestPosition(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, domainTrip.ID, domainTrip.DriverID) error {
			<-release
			return nil
		}).Times(9)
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() { w.Run(context.Background()) })
		}
		synctest.Wait()
		if w.queue.activeWorkers() != 4 || w.queue.Len() != 5 {
			t.Errorf("active = %d, queued = %d", w.queue.activeWorkers(), w.queue.Len())
		}
		w.queue.Close()
		close(release)
		wg.Wait()
		if w.queue.activeWorkers() != 0 || w.queue.Len() != 0 {
			t.Fatal("queue was not drained")
		}
	})
}

func TestPushHonorsTimeoutAndWorkerCancellation(t *testing.T) {
	for _, cancelWorker := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			w, trips, push := workerForTest(t)
			item := task(1, time.Now())
			w.queue.enqueue(item)
			w.queue.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			started := make(chan struct{})
			trips.EXPECT().NeedsPosition(gomock.Any(), item.StaleTrip).Return(true, nil)
			push.EXPECT().RequestPosition(gomock.Any(), item.ID, item.DriverID).DoAndReturn(func(ctx context.Context, _ domainTrip.ID, _ domainTrip.DriverID) error {
				close(started)
				<-ctx.Done()
				want := context.DeadlineExceeded
				if cancelWorker {
					want = context.Canceled
				}
				if !errors.Is(ctx.Err(), want) {
					t.Errorf("got %v, want %v", ctx.Err(), want)
				}
				return ctx.Err()
			})
			done := make(chan struct{})
			go func() { defer close(done); w.Run(ctx) }()
			<-started
			if cancelWorker {
				cancel()
			}
			<-done
			if w.queue.activeWorkers() != 0 {
				t.Fatal("task was not released")
			}
		})
	}
}
