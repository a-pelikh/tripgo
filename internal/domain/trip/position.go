package trip

import "time"

type Position struct {
	ID          int64
	TripID      ID
	Coordinates Coordinates
	RecordedAt  time.Time
}
