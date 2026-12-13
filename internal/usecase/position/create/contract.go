package create

import (
	"context"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

//go:generate go run go.uber.org/mock/mockgen@v0.6.0 -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test

type txManager interface {
	Do(ctx context.Context, fn func(context.Context) error) error
}

type positionRepository interface {
	Save(ctx context.Context, position domainTrip.Position) (domainTrip.Position, error)
}

type positionRequests interface {
	CancelPending(ctx context.Context, tripID domainTrip.ID)
}

type observer interface {
	PositionSaved(ctx context.Context)
}
