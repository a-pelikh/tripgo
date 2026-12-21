package outbox

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/a-pelikh/tripgo/internal/domain/outbox"
)

//go:generate go run go.uber.org/mock/mockgen@v0.6.0 -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test

type txManager interface {
	Do(ctx context.Context, fn func(context.Context) error) error
}

type repository interface {
	LockBatch(ctx context.Context, limit int) ([]outbox.Event, error)
	MarkPublished(ctx context.Context, id uuid.UUID) error
	MarkFailed(ctx context.Context, id uuid.UUID, reason string, delay time.Duration) error
	Pending(ctx context.Context) (int64, error)
}

type producer interface {
	Publish(ctx context.Context, event outbox.Event) error
}
