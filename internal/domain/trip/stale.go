package trip

import "time"

type StaleTrip struct {
	ID          ID
	DriverID    DriverID
	SilentSince time.Time
	UpdatedAt   time.Time
}
