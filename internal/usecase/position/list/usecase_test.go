package list_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/usecase/position/list"
)

type repository struct {
	filters []trip.PositionFilter
}

func (r *repository) ListFiltered(_ context.Context, id trip.ID, filter trip.PositionFilter) ([]trip.Position, error) {
	r.filters = append(r.filters, filter)
	return []trip.Position{{TripID: id}}, nil
}

func TestListPositions(t *testing.T) {
	t.Parallel()
	id := trip.ID(uuid.New())
	repo := &repository{}
	uc := list.New(repo)
	points, err := uc.Execute(t.Context(), id)
	if err != nil || len(points) != 1 || points[0].TripID != id {
		t.Fatalf("all positions: %v, %v", points, err)
	}
	at := time.Now().UTC()
	filter := trip.PositionFilter{From: &at, Limit: 10}
	if _, err := uc.ExecuteFiltered(t.Context(), id, filter); err != nil {
		t.Fatalf("filtered positions: %v", err)
	}
	var invalid trip.ValidationError
	if _, err := uc.ExecuteFiltered(t.Context(), id, trip.PositionFilter{Limit: -1}); !errors.As(err, &invalid) {
		t.Errorf("negative limit: %v", err)
	}
	if len(repo.filters) != 2 || repo.filters[0] != (trip.PositionFilter{}) || repo.filters[1] != filter {
		t.Errorf("repository received unexpected filters: %v", repo.filters)
	}
}
