package outbox_test

import (
	"testing"
	"time"

	"github.com/google/uuid"

	domainOutbox "github.com/a-pelikh/tripgo/internal/domain/outbox"
	"github.com/a-pelikh/tripgo/internal/repository/outbox"
)

func TestRequiresTransaction(t *testing.T) {
	t.Parallel()
	repo := outbox.New(nil, time.Second)
	ctx := t.Context()
	id := uuid.New()
	if err := repo.Enqueue(ctx, domainOutbox.Event{ID: id}); err == nil {
		t.Error("Enqueue succeeded outside a transaction")
	}
	if _, err := repo.LockBatch(ctx, 1); err == nil {
		t.Error("LockBatch succeeded outside a transaction")
	}
	if err := repo.MarkPublished(ctx, id); err == nil {
		t.Error("MarkPublished succeeded outside a transaction")
	}
	if err := repo.MarkFailed(ctx, id, "unavailable", time.Second); err == nil {
		t.Error("MarkFailed succeeded outside a transaction")
	}
}
