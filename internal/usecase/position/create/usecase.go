package create

import (
	"context"
	"fmt"
	"time"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

type UseCase struct {
	txManager txManager
	positions positionRepository
	requests  positionRequests
	observer  observer
}

func New(txManager txManager, positions positionRepository, requests positionRequests, observer observer) *UseCase {
	return &UseCase{txManager: txManager, positions: positions, requests: requests, observer: observer}
}

func (uc *UseCase) Execute(ctx context.Context, tripID domainTrip.ID, coordinates domainTrip.Coordinates, recordedAt time.Time) (domainTrip.Position, error) {
	point := domainTrip.Position{TripID: tripID, Coordinates: coordinates, RecordedAt: recordedAt}
	var saved domainTrip.Position
	if err := uc.txManager.Do(ctx, func(ctx context.Context) error {
		var err error
		saved, err = uc.positions.Save(ctx, point)
		return err
	}); err != nil {
		return domainTrip.Position{}, fmt.Errorf("save trip position: %w", err)
	}
	uc.requests.CancelPending(ctx, tripID)
	uc.observer.PositionSaved(ctx)
	return saved, nil
}
