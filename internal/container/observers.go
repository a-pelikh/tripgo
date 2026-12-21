package container

import (
	"context"
	"time"

	"github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/infra/telemetry"
	"github.com/a-pelikh/tripgo/internal/positionhub"
	"github.com/a-pelikh/tripgo/internal/producer/tripevents"
	"github.com/a-pelikh/tripgo/internal/repository/outbox"
	"github.com/a-pelikh/tripgo/internal/usecase/position/create"
)

type completionOutbox struct {
	repo *outbox.Repository
}

func (o completionOutbox) EnqueueCompletion(ctx context.Context, t trip.Trip) error {
	event, err := tripevents.NewCompletion(ctx, t)
	if err != nil {
		return err
	}
	return o.repo.Enqueue(ctx, event)
}

// TripCompleted вызывается сценарием завершения после успешного коммита.
type completionObserver struct {
	metrics *telemetry.TripObserver
	hub     *positionhub.Hub
}

func (o completionObserver) TripCompleted(ctx context.Context, t *trip.Trip) {
	o.metrics.TripCompleted(ctx, t)
	o.hub.Finish(t.ID())
}

type positionNotifier struct {
	save *create.UseCase
	hub  *positionhub.Hub
}

func (n positionNotifier) Execute(ctx context.Context, id trip.ID, coords trip.Coordinates, at time.Time) (trip.Position, error) {
	point, err := n.save.Execute(ctx, id, coords, at)
	if err == nil {
		n.hub.Publish(point)
	}
	return point, err
}
