package list

import (
	"context"
	"fmt"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

type UseCase struct {
	positions positionRepository
}

func New(positions positionRepository) *UseCase {
	return &UseCase{positions: positions}
}

func (uc *UseCase) Execute(ctx context.Context, tripID domainTrip.ID) ([]domainTrip.Position, error) {
	return uc.ExecuteFiltered(ctx, tripID, domainTrip.PositionFilter{})
}

func (uc *UseCase) ExecuteFiltered(ctx context.Context, tripID domainTrip.ID, filter domainTrip.PositionFilter) ([]domainTrip.Position, error) {
	if err := filter.Validate(); err != nil {
		return nil, err
	}
	positions, err := uc.positions.ListFiltered(ctx, tripID, filter)
	if err != nil {
		return nil, fmt.Errorf("get trip route: %w", err)
	}
	return positions, nil
}
