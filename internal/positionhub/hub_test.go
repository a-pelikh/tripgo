package positionhub_test

import (
	"testing"

	"github.com/google/uuid"
	"go.uber.org/goleak"

	"github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/positionhub"
)

func TestSubscribers(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	hub := positionhub.New(1)
	defer hub.Close()
	id := trip.ID(uuid.New())
	fast, done, cancel := hub.Subscribe(id)
	defer cancel()
	slow, overflow, stop := hub.Subscribe(id)
	defer stop()
	_, other, unsubscribe := hub.Subscribe(trip.ID(uuid.New()))
	defer unsubscribe()
	point := trip.Position{ID: 1, TripID: id}
	hub.Publish(point)
	if got := <-fast; got != point {
		t.Fatal("first point lost")
	}
	point.ID++
	hub.Publish(point)
	expectClosed(t, overflow)
	if (<-slow).ID != 1 || <-fast != point {
		t.Fatal("delivery to a slow subscriber affected other subscribers")
	}
	hub.Finish(id)
	expectClosed(t, done)
	select {
	case <-other:
		t.Fatal("closed unrelated stream")
	default:
	}
	hub.Close()
	expectClosed(t, other)
	_, after, release := hub.Subscribe(id)
	defer release()
	expectClosed(t, after)
}

func TestUnsubscribe(t *testing.T) {
	hub := positionhub.New(1)
	_, done, cancel := hub.Subscribe(trip.ID(uuid.New()))
	cancel()
	cancel()
	expectClosed(t, done)
}

func expectClosed(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	default:
		t.Fatal("subscription is still open")
	}
}
