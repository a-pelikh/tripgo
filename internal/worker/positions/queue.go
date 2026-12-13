package positions

import (
	"container/heap"
	"context"
	"sync"

	"go.opentelemetry.io/otel/trace"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

type Task struct {
	domainTrip.StaleTrip
	ScanSpan trace.SpanContext
}

type Queue struct {
	mu          sync.Mutex
	capacity    int
	items       taskHeap
	activeTrips map[domainTrip.ID]struct{} // Поездки в очереди или на обработке.
	changed     chan struct{}
	closed      bool
}

func NewQueue(capacity int) *Queue {
	return &Queue{
		capacity:    capacity,
		activeTrips: make(map[domainTrip.ID]struct{}),
		changed:     make(chan struct{}),
	}
}

const (
	queued    = "queued"
	duplicate = "duplicate"
	dropped   = "dropped"
)

func (q *Queue) enqueue(task Task) (result string, evicted *Task) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed || q.capacity <= 0 {
		return dropped, nil
	}
	if _, exists := q.activeTrips[task.ID]; exists {
		return duplicate, nil
	}
	if len(q.items) == q.capacity {
		newest := 0
		for i := range q.items {
			if q.items.Less(newest, i) {
				newest = i
			}
		}
		if compare(task, q.items[newest]) >= 0 {
			return dropped, nil
		}
		removed := q.remove(newest)
		evicted = &removed
	}
	heap.Push(&q.items, task)
	q.activeTrips[task.ID] = struct{}{}
	if len(q.items) == 1 {
		close(q.changed)
		q.changed = make(chan struct{})
	}
	return queued, evicted
}

// cancelPending снимает только ожидающую задачу. После Take поездка остаётся
// в activeTrips до вызова Done, чтобы сканер не добавил её повторно.
func (q *Queue) cancelPending(id domainTrip.ID) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.activeTrips[id]; !ok {
		return false
	}
	for i := range q.items {
		if q.items[i].ID == id {
			q.remove(i)
			return true
		}
	}
	return false
}

// remove вызывается под q.mu при отмене или вытеснении задачи.
func (q *Queue) remove(i int) Task {
	task := heap.Remove(&q.items, i).(Task)
	delete(q.activeTrips, task.ID)
	return task
}

func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

func (q *Queue) activeWorkers() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.activeTrips) - len(q.items)
}

// Take ждёт задачу. После закрытия очереди выдаёт оставшиеся задачи по приоритету.
func (q *Queue) Take(ctx context.Context) (Task, bool) {
	for ctx.Err() == nil {
		q.mu.Lock()
		if len(q.items) > 0 {
			task := heap.Pop(&q.items).(Task)
			q.mu.Unlock()
			return task, true
		}
		wait, closed := q.changed, q.closed
		q.mu.Unlock()
		if closed {
			break
		}
		select {
		case <-ctx.Done():
		case <-wait:
		}
	}
	return Task{}, false
}

// Done снимает отметку после обработки, чтобы следующий обход мог снова добавить поездку.
func (q *Queue) Done(id domainTrip.ID) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.activeTrips, id)
}

func (q *Queue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.closed {
		q.closed = true
		close(q.changed)
	}
}
