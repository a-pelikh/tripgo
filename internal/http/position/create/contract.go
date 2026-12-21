package create

import (
	"context"
	"time"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

//go:generate go run go.uber.org/mock/mockgen@v0.6.0 -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test

type useCase interface {
	Execute(ctx context.Context, tripID domainTrip.ID, coordinates domainTrip.Coordinates, recordedAt time.Time) (domainTrip.Position, error)
}
