package trip

import "time"

type Position struct {
	ID          int64
	TripID      ID
	Coordinates Coordinates
	RecordedAt  time.Time
}

// PositionFilter задаёт включительные границы по времени записи. Нулевой Limit снимает ограничение.
type PositionFilter struct {
	From, To *time.Time
	Limit    int32
}

func (f PositionFilter) Validate() error {
	if f.Limit < 0 {
		return invalid("limit", "must not be negative")
	}
	if f.From != nil && f.To != nil && f.From.After(*f.To) {
		return invalid("from", "must not be after to")
	}
	return nil
}
