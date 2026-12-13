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
	positions, err := uc.positions.ListByTripID(ctx, tripID)
	if err != nil {
		return nil, fmt.Errorf("get trip route: %w", err)
	}
	return positions, nil
}
