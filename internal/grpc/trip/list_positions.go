package trip

import (
	"context"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	tripv1 "github.com/a-pelikh/tripgo/internal/generated/trip/v1"
)

type listPositionsUseCase interface {
	ExecuteFiltered(ctx context.Context, id domainTrip.ID, filter domainTrip.PositionFilter) ([]domainTrip.Position, error)
}

func (s *tripService) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	id, err := parseTripID(req.GetTripId())
	if err != nil {
		return nil, err
	}
	from, err := parseOptionalTime(req.GetFrom(), "from")
	if err != nil {
		return nil, err
	}
	to, err := parseOptionalTime(req.GetTo(), "to")
	if err != nil {
		return nil, err
	}
	points, err := s.list.ExecuteFiltered(ctx, id, domainTrip.PositionFilter{From: from, To: to, Limit: req.GetLimit()})
	if err != nil {
		return nil, err
	}
	positions := make([]*tripv1.Position, len(points))
	for i := range points {
		positions[i] = toProtoPosition(points[i])
	}
	return &tripv1.ListPositionsResponse{Positions: positions}, nil
}
