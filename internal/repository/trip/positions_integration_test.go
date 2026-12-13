//go:build integration

package trip_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/infra/postgres/transaction"
	positionRepository "github.com/a-pelikh/tripgo/internal/repository/position"
)

func TestPositionSaveWithoutOuterTransaction(t *testing.T) {
	pool, trips := openRepository(t)
	repo := positionRepository.New(pool, queryTimeout)
	ctx := context.Background()
	trip := newTrip(t)
	cleanupTrip(t, pool, trip.ID())
	if err := trips.Save(ctx, trip); err != nil {
		t.Fatal(err)
	}
	point := domainTrip.Position{TripID: trip.ID(), Coordinates: trip.StartPoint(), RecordedAt: trip.StartedAt()}
	saved, err := repo.Save(ctx, point)
	if err != nil {
		t.Fatal(err)
	}
	route, err := repo.ListByTripID(ctx, trip.ID())
	if err != nil || len(route) != 1 || route[0].ID != saved.ID {
		t.Fatalf("route after standalone save = %+v, err = %v", route, err)
	}
	var last time.Time
	if err := pool.QueryRow(ctx, "SELECT last_position_at FROM trips WHERE id = $1", uuid.UUID(trip.ID())).Scan(&last); err != nil {
		t.Fatal(err)
	}
	if !last.Equal(point.RecordedAt) {
		t.Fatalf("last_position_at = %v, want %v", last, point.RecordedAt)
	}
}

func TestPositionRepositoryUsesOuterTransaction(t *testing.T) {
	pool, trips := openRepository(t)
	repo := positionRepository.New(pool, queryTimeout)
	manager := transaction.New(slog.New(slog.NewTextHandler(io.Discard, nil)), pool, queryTimeout)
	ctx := context.Background()
	trip := newTrip(t)
	cleanupTrip(t, pool, trip.ID())
	rollback := errors.New("roll back test trip")
	err := manager.Do(ctx, func(txCtx context.Context) error {
		if err := trips.Save(txCtx, trip); err != nil {
			return err
		}
		route, err := repo.ListByTripID(txCtx, trip.ID())
		if err != nil {
			return err
		}
		if len(route) != 0 {
			t.Errorf("new trip has positions: %+v", route)
		}
		saved, err := repo.Save(txCtx, domainTrip.Position{TripID: trip.ID(), Coordinates: trip.StartPoint(), RecordedAt: trip.StartedAt()})
		if err != nil {
			return err
		}
		route, err = repo.ListByTripID(txCtx, trip.ID())
		if err != nil {
			return err
		}
		if len(route) != 1 || route[0].ID != saved.ID {
			t.Errorf("uncommitted route = %+v, want position %d", route, saved.ID)
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatalf("transaction error = %v", err)
	}
	if _, err := repo.ListByTripID(ctx, trip.ID()); !errors.Is(err, domainTrip.ErrTripNotFound) {
		t.Fatalf("route after rollback: error = %v, want ErrTripNotFound", err)
	}
}

func TestRecheckBeforePositionPush(t *testing.T) {
	pool, trips := openRepository(t)
	repo := positionRepository.New(pool, queryTimeout)
	ctx := context.Background()
	trip := newTrip(t)
	cleanupTrip(t, pool, trip.ID())
	candidate := domainTrip.StaleTrip{ID: trip.ID(), DriverID: trip.DriverID(), SilentSince: trip.StartedAt()}
	check := func(want bool) {
		t.Helper()
		got, err := repo.NeedsPosition(ctx, candidate)
		if err != nil || got != want {
			t.Fatalf("NeedsPosition = %t, %v; want %t", got, err, want)
		}
	}
	refreshCandidate := func() {
		t.Helper()
		err := pool.QueryRow(ctx, "SELECT updated_at FROM trips WHERE id = $1", uuid.UUID(trip.ID())).Scan(&candidate.UpdatedAt)
		if err != nil {
			t.Fatal(err)
		}
	}
	check(false)
	if err := trips.Save(ctx, trip); err != nil {
		t.Fatal(err)
	}
	refreshCandidate()
	check(true)
	point := domainTrip.Position{TripID: trip.ID(), RecordedAt: trip.StartedAt(), Coordinates: trip.StartPoint()}
	// Даже опоздавшая точка отменяет уже поставленный запрос.
	for _, offset := range []time.Duration{0, time.Minute, -time.Minute} {
		point.RecordedAt = trip.StartedAt().Add(offset)
		if _, err := repo.Save(ctx, point); err != nil {
			t.Fatal(err)
		}
		check(false)
		refreshCandidate()
		check(true)
	}
	if err := trip.Finish(time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := trips.Save(ctx, trip); err != nil {
		t.Fatal(err)
	}
	check(false)
}

func TestPositionFiltersAndLastPosition(t *testing.T) {
	pool, trips := openRepository(t)
	repo := positionRepository.New(pool, queryTimeout)
	ctx := t.Context()
	trip := newTrip(t)
	cleanupTrip(t, pool, trip.ID())
	if err := trips.Save(ctx, trip); err != nil {
		t.Fatal(err)
	}

	from := trip.StartedAt()
	to := from.Add(time.Second)
	newest := to.Add(time.Second)
	for _, at := range []time.Time{newest, from.Add(-time.Second), to, from} {
		p := domainTrip.Position{TripID: trip.ID(), RecordedAt: at, Coordinates: trip.StartPoint()}
		if _, err := repo.Save(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	stored, err := trips.Fetch(ctx, trip.ID())
	if err != nil || stored.LastPositionAt() == nil || !stored.LastPositionAt().Equal(newest) {
		t.Fatalf("last position = %v, err = %v", stored.LastPositionAt(), err)
	}

	filter := domainTrip.PositionFilter{From: &from, To: &to}
	route, err := repo.ListFiltered(ctx, trip.ID(), filter)
	if err != nil || len(route) != 2 || !route[0].RecordedAt.Equal(from) || !route[1].RecordedAt.Equal(to) {
		t.Fatalf("expected both boundaries, got %+v, err = %v", route, err)
	}
	filter.Limit = 1
	route, err = repo.ListFiltered(ctx, trip.ID(), filter)
	if err != nil || len(route) != 1 || !route[0].RecordedAt.Equal(from) {
		t.Fatalf("expected first point only, got %+v, err = %v", route, err)
	}
}
