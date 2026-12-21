package trip

import (
	"context"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	tripv1 "github.com/a-pelikh/tripgo/internal/generated/trip/v1"
)

type createTripUseCase interface {
	Execute(ctx context.Context, userID domainTrip.UserID, driverID domainTrip.DriverID, start, end domainTrip.Coordinates, price int64) (domainTrip.Trip, error)
}

func (s *tripService) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	user, err := parseUUID(req.GetUserId(), "user_id")
	if err != nil {
		return nil, err
	}
	driver, err := parseUUID(req.GetDriverId(), "driver_id")
	if err != nil {
		return nil, err
	}
	start, err := parseCoordinates(req.GetStartPoint(), "start_point")
	if err != nil {
		return nil, err
	}
	end, err := parseCoordinates(req.GetEndPoint(), "end_point")
	if err != nil {
		return nil, err
	}
	entity, err := s.create.Execute(ctx, domainTrip.UserID(user), domainTrip.DriverID(driver), start, end, req.GetPrice())
	if err != nil {
		return nil, err
	}
	return toProtoTrip(entity), nil
}
