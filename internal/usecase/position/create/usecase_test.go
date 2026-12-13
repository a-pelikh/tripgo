package create_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/usecase/position/create"
)

func TestPositionSavedOnlyAfterCommit(t *testing.T) {
	commitErr := errors.New("commit failed")
	for _, tc := range []struct {
		name string
		err  error
	}{{"committed", nil}, {"commit failed", commitErr}} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			tx := NewMocktxManager(ctrl)
			repo := NewMockpositionRepository(ctrl)
			requests := NewMockpositionRequests(ctrl)
			observer := NewMockobserver(ctrl)
			ctx := context.Background()
			point := domainTrip.Position{TripID: domainTrip.ID(uuid.New()), RecordedAt: time.Now().UTC()}
			saved := point
			saved.ID = 42
			txCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			tx.EXPECT().Do(ctx, gomock.Any()).DoAndReturn(func(_ context.Context, fn func(context.Context) error) error {
				if err := fn(txCtx); err != nil {
					return err
				}
				return tc.err
			})
			repo.EXPECT().Save(txCtx, point).Return(saved, nil)
			if tc.err == nil {
				requests.EXPECT().CancelPending(ctx, point.TripID)
				observer.EXPECT().PositionSaved(ctx)
			}
			got, err := create.New(tx, repo, requests, observer).Execute(ctx, point.TripID, point.Coordinates, point.RecordedAt)
			if !errors.Is(err, tc.err) {
				t.Fatalf("Execute() error = %v, want %v", err, tc.err)
			}
			if tc.err == nil && got != saved {
				t.Fatalf("Execute() = %+v, want %+v", got, saved)
			}
		})
	}
}
