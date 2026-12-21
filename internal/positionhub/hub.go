package positionhub

import (
	"sync"

	"github.com/a-pelikh/tripgo/internal/domain/trip"
)

type subscription struct {
	points chan trip.Position
	done   chan struct{}
}

type Hub struct {
	mu          sync.Mutex
	capacity    int
	subscribers map[trip.ID]map[*subscription]struct{}
}

func New(capacity int) *Hub {
	return &Hub{capacity: capacity, subscribers: make(map[trip.ID]map[*subscription]struct{})}
}

func (h *Hub) Subscribe(id trip.ID) (<-chan trip.Position, <-chan struct{}, func()) {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := &subscription{points: make(chan trip.Position, h.capacity), done: make(chan struct{})}
	if h.subscribers == nil {
		close(s.done)
		return s.points, s.done, func() {}
	}
	if h.subscribers[id] == nil {
		h.subscribers[id] = make(map[*subscription]struct{})
	}
	h.subscribers[id][s] = struct{}{}
	return s.points, s.done, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.remove(id, s)
	}
}

func (h *Hub) remove(id trip.ID, s *subscription) {
	if _, ok := h.subscribers[id][s]; !ok {
		return
	}
	delete(h.subscribers[id], s)
	if len(h.subscribers[id]) == 0 {
		delete(h.subscribers, id)
	}
	close(s.done)
}

func (h *Hub) Publish(point trip.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subscribers[point.TripID] {
		select {
		case s.points <- point:
		default:
			h.remove(point.TripID, s)
		}
	}
}

func (h *Hub) Finish(id trip.ID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subscribers[id] {
		h.remove(id, s)
	}
}

func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, group := range h.subscribers {
		for s := range group {
			close(s.done)
		}
	}
	h.subscribers = nil
}
