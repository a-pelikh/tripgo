package create

import (
	"github.com/google/uuid"

	"github.com/a-pelikh/tripgo/api"
	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

func toAPI(position domainTrip.Position) api.TripPosition {
	return api.TripPosition{
		Id:     position.ID,
		TripId: uuid.UUID(position.TripID),
		Coordinates: api.Coordinates{
			Latitude:  position.Coordinates.Latitude(),
			Longitude: position.Coordinates.Longitude(),
		},
		RecordedAt: position.RecordedAt,
	}
}
