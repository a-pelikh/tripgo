package tripcommands

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/a-pelikh/tripgo/internal/domain/trip"
)

type command struct {
	CommandID  uuid.UUID `json:"command_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	StartPoint point     `json:"start_point"`
	EndPoint   point     `json:"end_point"`
	Price      *int64    `json:"price"`
	IssuedAt   time.Time `json:"issued_at"`
}

type point struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

func (p point) coordinates(field string) (trip.Coordinates, error) {
	if p.Latitude == nil || p.Longitude == nil {
		return trip.Coordinates{}, trip.ValidationError{Field: field, Reason: "latitude and longitude are required"}
	}
	coords, err := trip.NewCoordinates(*p.Latitude, *p.Longitude)
	if err != nil {
		return trip.Coordinates{}, fmt.Errorf("%s: %w", field, err)
	}
	return coords, nil
}

func (c *command) validate() error {
	const uuidRequired = "non-empty UUID required"
	_, offset := c.IssuedAt.Zone()
	switch {
	case c.CommandID == uuid.Nil:
		return trip.ValidationError{Field: "command_id", Reason: uuidRequired}
	case c.UserID == uuid.Nil:
		return trip.ValidationError{Field: "user_id", Reason: uuidRequired}
	case c.DriverID == uuid.Nil:
		return trip.ValidationError{Field: "driver_id", Reason: uuidRequired}
	case c.IssuedAt.IsZero() || offset != 0:
		return trip.ValidationError{Field: "issued_at", Reason: "UTC timestamp required"}
	case c.Price == nil || *c.Price < 0:
		return trip.ValidationError{Field: "price", Reason: "non-negative price required"}
	}
	return nil
}

func (h *Handler) execute(ctx context.Context, c *command) (bool, error) {
	if err := c.validate(); err != nil {
		return false, err
	}
	start, err := c.StartPoint.coordinates("start_point")
	if err != nil {
		return false, err
	}
	end, err := c.EndPoint.coordinates("end_point")
	if err != nil {
		return false, err
	}
	return h.uc.ExecuteCommand(ctx, c.CommandID, trip.UserID(c.UserID), trip.DriverID(c.DriverID), start, end, *c.Price)
}
