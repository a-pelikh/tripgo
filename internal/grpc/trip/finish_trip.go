package trip

import (
	"context"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	tripv1 "github.com/a-pelikh/tripgo/internal/generated/trip/v1"
)

type finishTripUseCase interface {
	Execute(ctx context.Context, id domainTrip.ID) (domainTrip.Trip, error)
}

func (s *tripService) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	id, err := parseTripID(req.GetTripId())
	if err != nil {
		return nil, err
	}
	entity, err := s.finish.Execute(ctx, id)
	if err != nil {
		return nil, err
	}
	return toProtoTrip(entity), nil
}
