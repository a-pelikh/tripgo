package list

import (
	"context"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

type positionRepository interface {
	ListFiltered(ctx context.Context, tripID domainTrip.ID, filter domainTrip.PositionFilter) ([]domainTrip.Position, error)
}
