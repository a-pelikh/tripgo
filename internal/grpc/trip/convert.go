package trip

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	tripv1 "github.com/a-pelikh/tripgo/internal/generated/trip/v1"
)

func parseUUID(value, field string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, domainTrip.ValidationError{Field: field, Reason: "expected a non-zero UUID"}
	}
	return id, nil
}

func parseTripID(value string) (domainTrip.ID, error) {
	id, err := parseUUID(value, "trip_id")
	return domainTrip.ID(id), err
}

func parseCoordinates(point *tripv1.Coordinates, field string) (domainTrip.Coordinates, error) {
	if point == nil {
		return domainTrip.Coordinates{}, domainTrip.ValidationError{Field: field, Reason: "required"}
	}
	return domainTrip.NewCoordinates(point.GetLatitude(), point.GetLongitude())
}

func parseTime(value *timestamppb.Timestamp, field string) (time.Time, error) {
	if err := value.CheckValid(); err != nil {
		return time.Time{}, domainTrip.ValidationError{Field: field, Reason: "expected a valid timestamp"}
	}
	return value.AsTime(), nil
}

func parseOptionalTime(value *timestamppb.Timestamp, field string) (*time.Time, error) {
	if value == nil {
		return nil, nil
	}
	at, err := parseTime(value, field)
	if err != nil {
		return nil, err
	}
	return &at, nil
}

func toProtoTimestamp(at *time.Time) *timestamppb.Timestamp {
	if at == nil || at.IsZero() {
		return nil
	}
	return timestamppb.New(*at)
}

func toProtoCoordinates(coords domainTrip.Coordinates) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: coords.Latitude(), Longitude: coords.Longitude()}
}

func toProtoTrip(entity domainTrip.Trip) *tripv1.Trip {
	status := tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	switch entity.Status() {
	case domainTrip.StatusActive:
		status = tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case domainTrip.StatusCompleted:
		status = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	}
	started := entity.StartedAt()
	return &tripv1.Trip{
		Id:             uuid.UUID(entity.ID()).String(),
		UserId:         uuid.UUID(entity.UserID()).String(),
		DriverId:       uuid.UUID(entity.DriverID()).String(),
		StartPoint:     toProtoCoordinates(entity.StartPoint()),
		EndPoint:       toProtoCoordinates(entity.EndPoint()),
		Price:          entity.Price(),
		Status:         status,
		StartedAt:      toProtoTimestamp(&started),
		FinishedAt:     toProtoTimestamp(entity.FinishedAt()),
		LastPositionAt: toProtoTimestamp(entity.LastPositionAt()),
	}
}

func toProtoPosition(entity domainTrip.Position) *tripv1.Position {
	return &tripv1.Position{
		Id:          entity.ID,
		TripId:      uuid.UUID(entity.TripID).String(),
		Coordinates: toProtoCoordinates(entity.Coordinates),
		RecordedAt:  toProtoTimestamp(&entity.RecordedAt),
	}
}
