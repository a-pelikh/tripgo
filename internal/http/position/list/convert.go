package list

import (
	"github.com/google/uuid"

	"github.com/a-pelikh/tripgo/api"
	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

func toAPI(positions []domainTrip.Position) api.TripPositionsResponse {
	points := make([]api.TripPosition, len(positions))
	for i, position := range positions {
		points[i] = api.TripPosition{
			Id:     position.ID,
			TripId: uuid.UUID(position.TripID),
			Coordinates: api.Coordinates{
				Latitude:  position.Coordinates.Latitude(),
				Longitude: position.Coordinates.Longitude(),
			},
			RecordedAt: position.RecordedAt,
		}
	}
	return api.TripPositionsResponse{Positions: points}
}
