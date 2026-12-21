package create_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/usecase/trip/create"
)

func TestExecuteCommand(t *testing.T) {
	t.Parallel()

	errDB := errors.New("database unavailable")
	for _, tc := range []struct {
		name       string
		duplicate  bool
		insertErr  error
		saveErr    error
		historyErr error
		commitErr  error
		wantErr    error
	}{
		{name: "created"},
		{name: "duplicate", duplicate: true},
		{name: "inbox unavailable", insertErr: errDB, wantErr: errDB},
		{name: "busy driver", saveErr: domainTrip.ErrDriverBusy, wantErr: domainTrip.ErrDriverBusy},
		{name: "history unavailable", historyErr: errDB, wantErr: errDB},
		{name: "commit failure", commitErr: errDB, wantErr: errDB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo := NewMocktripRepository(ctrl)
			tx := NewMocktxManager(ctrl)
			observer := NewMockobserver(ctrl)
			commands := NewMockcommandRepository(ctrl)
			commandID := uuid.New()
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
			var tripID domainTrip.ID
			inserted := !tc.duplicate && tc.insertErr == nil
			commands.EXPECT().TryInsert(txCtx, commandID, gomock.Any()).DoAndReturn(
				func(_ context.Context, _ uuid.UUID, id domainTrip.ID) (bool, error) {
					tripID = id
					return inserted, tc.insertErr
				},
			)
			if inserted {
				repo.EXPECT().Save(txCtx, gomock.Any()).DoAndReturn(func(_ context.Context, entity domainTrip.Trip) error {
					if entity.ID() != tripID {
						t.Errorf("saved trip ID = %v, reserved %v", entity.ID(), tripID)
					}
					return tc.saveErr
				})
				if tc.saveErr == nil {
					repo.EXPECT().SaveHistory(txCtx, gomock.Any(), nil, domainTrip.StatusActive, "trip created").Return(tc.historyErr)
				}
			}
			if !tc.duplicate && tc.wantErr == nil {
				observer.EXPECT().TripCreated(ctx, gomock.Any()).Do(func(_ context.Context, entity *domainTrip.Trip) {
					if !committed || entity.ID() != tripID {
						t.Errorf("TripCreated before commit or for wrong trip %v", entity.ID())
					}
				})
			}

			uc := create.NewCommand(create.New(tx, repo, observer), commands)
			start, end := coordinates(t)
			duplicate, err := uc.ExecuteCommand(ctx, commandID, domainTrip.UserID(uuid.New()), domainTrip.DriverID(uuid.New()), start, end, 1450)
			if !errors.Is(err, tc.wantErr) || duplicate != tc.duplicate {
				t.Fatalf("ExecuteCommand() = (%t, %v), want (%t, %v)", duplicate, err, tc.duplicate, tc.wantErr)
			}
		})
	}
}

func TestExecuteCommandValidatesBeforeTransaction(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	creator := create.New(NewMocktxManager(ctrl), NewMocktripRepository(ctrl), NewMockobserver(ctrl))
	uc := create.NewCommand(creator, NewMockcommandRepository(ctrl))
	start, end := coordinates(t)
	for _, tc := range []struct {
		id    uuid.UUID
		price int64
		field string
	}{
		{uuid.Nil, 1450, "command_id"},
		{uuid.New(), -1, "price"},
	} {
		_, err := uc.ExecuteCommand(t.Context(), tc.id, domainTrip.UserID(uuid.New()), domainTrip.DriverID(uuid.New()), start, end, tc.price)
		var validation domainTrip.ValidationError
		if !errors.As(err, &validation) || validation.Field != tc.field {
			t.Fatalf("ExecuteCommand() error = %v, want %s validation error", err, tc.field)
		}
	}
}
