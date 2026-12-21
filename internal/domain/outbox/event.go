package outbox

import (
	"time"

	"github.com/google/uuid"

	"github.com/a-pelikh/tripgo/internal/domain/trip"
)

// Event хранит неизменное тело события и его идентификатор между попытками доставки.
type Event struct {
	ID           uuid.UUID
	TripID       trip.ID
	Type         string
	Payload      []byte
	TraceContext map[string]string
	CreatedAt    time.Time
	Attempts     int
}
