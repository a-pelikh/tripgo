package finish_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	tripFinish "github.com/a-pelikh/tripgo/internal/usecase/trip/finish"
)

func TestUseCaseExecuteTransaction(t *testing.T) {
	t.Parallel()

	errDB := errors.New("database unavailable")
	for _, tc := range []struct {
		name       string
		fetchErr   error
		saveErr    error
		historyErr error
		outboxErr  error
		commitErr  error
		wantErr    error
	}{
		{name: "completed"},
		{name: "fetch failed", fetchErr: errDB, wantErr: errDB},
		{name: "save failed", saveErr: errDB, wantErr: errDB},
		{name: "history failed", historyErr: errDB, wantErr: errDB},
		{name: "outbox failed", outboxErr: errDB, wantErr: errDB},
		{name: "commit failed", commitErr: errDB, wantErr: errDB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				repo := NewMocktripRepository(ctrl)
				tx := NewMocktxManager(ctrl)
				outbox := NewMockoutbox(ctrl)
				observer := NewMockobserver(ctrl)
				ctx := t.Context()
				txCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				committed := false
				tx.EXPECT().Do(ctx, gomock.Any()).DoAndReturn(func(_ context.Context, fn func(context.Context) error) error {
					if err := fn(txCtx); err != nil {
						return err
					}
					committed = tc.commitErr == nil
					return tc.commitErr
				})

				active := activeTrip(t)
				completed := active
				if err := completed.Finish(time.Now().UTC()); err != nil {
					t.Fatal(err)
				}
				from := domainTrip.StatusActive
				last := repo.EXPECT().Fetch(txCtx, active.ID()).Return(active, tc.fetchErr)
				if tc.fetchErr == nil {
					last = repo.EXPECT().Save(txCtx, completed).After(last).Return(tc.saveErr)
				}
				if tc.fetchErr == nil && tc.saveErr == nil {
					last = repo.EXPECT().SaveHistory(txCtx, active.ID(), &from, domainTrip.StatusCompleted, "trip completed").After(last).Return(tc.historyErr)
				}
				if tc.fetchErr == nil && tc.saveErr == nil && tc.historyErr == nil {
					outbox.EXPECT().EnqueueCompletion(txCtx, completed).After(last).Return(tc.outboxErr)
				}
				if tc.wantErr == nil {
					observer.EXPECT().TripCompleted(ctx, &completed).Do(func(context.Context, *domainTrip.Trip) {
						if !committed {
							t.Error("TripCompleted called before commit")
						}
					})
				}

				result, err := tripFinish.New(tx, repo, outbox, observer).Execute(ctx, active.ID())
				if !errors.Is(err, tc.wantErr) || committed != (tc.wantErr == nil) {
					t.Fatalf("Execute() error = %v, committed = %t, want error %v", err, committed, tc.wantErr)
				}
				if err == nil && (result.Status() != domainTrip.StatusCompleted || result.FinishedAt() == nil) {
					t.Fatalf("finished trip = status %q, finished_at %v", result.Status(), result.FinishedAt())
				}
			})
		})
	}
}

func TestUseCaseExecuteCompletedTrip(t *testing.T) {
	t.Parallel()

	tripEntity := activeTrip(t)
	if err := tripEntity.Finish(time.Now().UTC()); err != nil {
		t.Fatalf("finish trip: %v", err)
	}
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)
	outbox := NewMockoutbox(ctrl)
	observer := NewMockobserver(ctrl)
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		return fn(ctx)
	})
	repo.EXPECT().Fetch(gomock.Any(), tripEntity.ID()).Return(tripEntity, nil)

	_, err := tripFinish.New(tx, repo, outbox, observer).Execute(t.Context(), tripEntity.ID())

	if !errors.Is(err, domainTrip.ErrTripCompleted) {
		t.Fatalf("Execute() error = %v, want ErrTripCompleted", err)
	}
}

func activeTrip(t *testing.T) domainTrip.Trip {
	t.Helper()
	start, _ := domainTrip.NewCoordinates(59.9, 30.3)
	end, _ := domainTrip.NewCoordinates(59.8, 30.4)
	entity, err := domainTrip.New(
		domainTrip.ID(uuid.New()),
		domainTrip.UserID(uuid.New()),
		domainTrip.DriverID(uuid.New()),
		start,
		end,
		1450,
		domainTrip.StatusActive,
		time.Now().UTC(),
		nil,
	)
	if err != nil {
		t.Fatalf("create trip: %v", err)
	}
	return entity
}
