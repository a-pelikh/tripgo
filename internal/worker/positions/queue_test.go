package positions

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"go.uber.org/goleak"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func task(n int, since time.Time) Task {
	var id domainTrip.ID
	binary.BigEndian.PutUint64(id[8:], uint64(n)) //nolint:gosec // В тестах используются положительные номера.
	return Task{StaleTrip: domainTrip.StaleTrip{ID: id, SilentSince: since}}
}

func TestQueuePriorityAndCapacity(t *testing.T) {
	q := NewQueue(3)
	at := time.Now()
	middle := task(2, at)
	old := task(1, at.Add(-time.Minute))
	recent := task(3, at.Add(time.Minute))
	oldest := task(4, at.Add(-time.Hour))
	for _, item := range []Task{middle, recent, old} {
		if result, _ := q.enqueue(item); result != queued {
			t.Fatal(result)
		}
	}
	if result, _ := q.enqueue(middle); result != duplicate {
		t.Fatal(result)
	}
	if result, evicted := q.enqueue(oldest); result != queued || evicted == nil || evicted.ID != recent.ID {
		t.Fatalf("enqueue oldest: %s, evicted %+v", result, evicted)
	}
	if result, _ := q.enqueue(recent); result != dropped {
		t.Fatal(result)
	}
	q.Close()
	for _, want := range []Task{oldest, old, middle} {
		got, ok := q.Take(context.Background())
		if !ok || got.ID != want.ID {
			t.Fatalf("take = %+v, want %+v", got, want)
		}
	}
	if _, ok := q.Take(context.Background()); ok {
		t.Fatal("closed queue should be drained")
	}
}

func TestTakeWaitsForWorkOrCancellation(t *testing.T) {
	q := NewQueue(2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	got := make(chan bool, 1)
	go func() { _, ok := q.Take(ctx); got <- ok }()
	q.enqueue(task(1, time.Now()))
	if !<-got {
		t.Fatal("waiting consumer missed task")
	}
	go func() { _, ok := q.Take(ctx); got <- ok }()
	cancel()
	if <-got {
		t.Fatal("cancelled consumer returned a task")
	}
}

func TestQueueEvictsByPriorityWhenTimesMatch(t *testing.T) {
	q := NewQueue(7)
	at := time.Now()
	// При одинаковом времени порядок определяется по ID поездки.
	for _, id := range []int{5, 9, 3, 12, 8, 2, 10} {
		q.enqueue(task(id, at))
	}
	for _, pair := range [][2]int{{7, 12}, {1, 10}} {
		result, evicted := q.enqueue(task(pair[0], at))
		if result != queued || evicted == nil || evicted.ID != task(pair[1], at).ID {
			t.Fatalf("added %d: result %s, evicted %+v, want %d", pair[0], result, evicted, pair[1])
		}
	}
	q.Close()
	for _, want := range []int{1, 2, 3, 5, 7, 8, 9} {
		got, ok := q.Take(context.Background())
		if !ok || got.ID != task(want, at).ID {
			t.Fatalf("take returned %+v, want %d", got, want)
		}
	}
}

func TestCancelPendingReleasesSlotAndPreservesPriority(t *testing.T) {
	q := NewQueue(5)
	at := time.Now()
	for _, id := range []int{1, 2, 5, 3, 4} {
		q.enqueue(task(id, at))
	}
	retry := task(2, at.Add(time.Minute))
	if !q.cancelPending(retry.ID) {
		t.Fatal("pending task was not cancelled")
	}
	if q.cancelPending(retry.ID) {
		t.Fatal("same task was cancelled twice")
	}
	if q.Len() != 4 || q.activeWorkers() != 0 {
		t.Fatalf("queued = %d, active = %d", q.Len(), q.activeWorkers())
	}
	if result, evicted := q.enqueue(retry); result != queued || evicted != nil {
		t.Fatalf("requeue cancelled trip: %s, evicted %+v", result, evicted)
	}
	q.Close()
	for _, want := range []int{1, 3, 4, 5, 2} {
		got, ok := q.Take(context.Background())
		if !ok || got.ID != task(want, at).ID {
			t.Fatalf("take returned %+v, want %d", got, want)
		}
	}
}

func TestInFlightTripIsNotQueuedTwice(t *testing.T) {
	q := NewQueue(1)
	item := task(1, time.Now())
	q.enqueue(item)
	q.Take(context.Background())
	if q.cancelPending(item.ID) || q.activeWorkers() != 1 {
		t.Fatal("in-flight task should stay active until Done")
	}
	if result, _ := q.enqueue(item); result != duplicate {
		t.Fatal(result)
	}
	q.Done(item.ID)
	if result, _ := q.enqueue(item); result != queued {
		t.Fatal(result)
	}
}
