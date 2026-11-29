package list

import (
	"context"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

type positionRepository interface {
	ListByTripID(ctx context.Context, tripID domainTrip.ID) ([]domainTrip.Position, error)
}
