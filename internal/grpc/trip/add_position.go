package trip

import (
	"context"
	"time"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	tripv1 "github.com/a-pelikh/tripgo/internal/generated/trip/v1"
)

type addPositionUseCase interface {
	Execute(ctx context.Context, id domainTrip.ID, coords domainTrip.Coordinates, recordedAt time.Time) (domainTrip.Position, error)
}

func (s *tripService) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	id, err := parseTripID(req.GetTripId())
	if err != nil {
		return nil, err
	}
	coords, err := parseCoordinates(req.GetCoordinates(), "coordinates")
	if err != nil {
		return nil, err
	}
	recordedAt, err := parseTime(req.GetRecordedAt(), "recorded_at")
	if err != nil {
		return nil, err
	}
	if err := domainTrip.ValidateRecordedAt(recordedAt, time.Now()); err != nil {
		return nil, err
	}
	saved, err := s.add.Execute(ctx, id, coords, recordedAt)
	if err != nil {
		return nil, err
	}
	return toProtoPosition(saved), nil
}
