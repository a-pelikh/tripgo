package processedcommand_test

import (
	"testing"
	"time"

	"github.com/google/uuid"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/repository/processedcommand"
)

func TestTryInsertRequiresTransaction(t *testing.T) {
	t.Parallel()

	repo := processedcommand.New(time.Second)
	inserted, err := repo.TryInsert(t.Context(), uuid.New(), domainTrip.ID(uuid.New()))
	if err == nil || inserted {
		t.Fatalf("TryInsert() outside transaction = (%t, %v), want false and an error", inserted, err)
	}
}
