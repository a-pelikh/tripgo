package create

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

const tripCreatedReason = "trip created"

type UseCase struct {
	txManager txManager
	tripRepo  tripRepository
	observer  observer
}

func New(txManager txManager, tripRepo tripRepository, observer observer) *UseCase {
	return &UseCase{txManager: txManager, tripRepo: tripRepo, observer: observer}
}

func (uc *UseCase) Execute(
	ctx context.Context,
	userID domainTrip.UserID,
	driverID domainTrip.DriverID,
	startPoint domainTrip.Coordinates,
	endPoint domainTrip.Coordinates,
	price int64,
) (domainTrip.Trip, error) {
	entity, _, err := uc.create(ctx, userID, driverID, startPoint, endPoint, price, nil)
	return entity, err
}

func (uc *UseCase) create(
	ctx context.Context,
	userID domainTrip.UserID,
	driverID domainTrip.DriverID,
	startPoint, endPoint domainTrip.Coordinates,
	price int64,
	reserve func(context.Context, domainTrip.ID) (bool, error),
) (domainTrip.Trip, bool, error) {
	tripEntity, err := domainTrip.New(
		domainTrip.ID(uuid.New()),
		userID,
		driverID,
		startPoint,
		endPoint,
		price,
		domainTrip.StatusActive,
		time.Now().UTC(),
		nil,
	)
	if err != nil {
		return domainTrip.Trip{}, false, fmt.Errorf("create trip entity: %w", err)
	}

	var duplicate bool
	err = uc.txManager.Do(ctx, func(ctx context.Context) error {
		if reserve != nil {
			inserted, err := reserve(ctx, tripEntity.ID())
			if err != nil {
				return fmt.Errorf("reserve command: %w", err)
			}
			if !inserted {
				duplicate = true
				return nil
			}
		}
		if err := uc.tripRepo.Save(ctx, tripEntity); err != nil {
			return fmt.Errorf("create trip: %w", err)
		}
		if err := uc.tripRepo.SaveHistory(ctx, tripEntity.ID(), nil, domainTrip.StatusActive, tripCreatedReason); err != nil {
			return fmt.Errorf("record initial trip status: %w", err)
		}
		return nil
	})
	if err != nil {
		return domainTrip.Trip{}, false, err
	}
	if duplicate {
		return domainTrip.Trip{}, true, nil
	}

	uc.observer.TripCreated(ctx, &tripEntity)
	return tripEntity, false, nil
}
