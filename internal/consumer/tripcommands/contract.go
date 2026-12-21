package tripcommands

import (
	"context"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/a-pelikh/tripgo/internal/domain/trip"
)

//go:generate go run go.uber.org/mock/mockgen@v0.6.0 -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test

type useCase interface {
	ExecuteCommand(ctx context.Context, commandID uuid.UUID, userID trip.UserID, driverID trip.DriverID, start, end trip.Coordinates, price int64) (bool, error)
}

type producer interface {
	Produce(ctx context.Context, record *kgo.Record) error
}
