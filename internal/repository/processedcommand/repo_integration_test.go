//go:build integration

package processedcommand_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/infra/postgres/transaction"
	"github.com/a-pelikh/tripgo/internal/repository/processedcommand"
	tripRepository "github.com/a-pelikh/tripgo/internal/repository/trip"
	"github.com/a-pelikh/tripgo/internal/usecase/trip/create"
)

const queryTimeout = 5 * time.Second

type observer struct{}

func (observer) TripCreated(context.Context, *domainTrip.Trip) {}

func TestConcurrentCommandDelivery(t *testing.T) {
	driverID := domainTrip.DriverID(uuid.New())
	pool, manager := openDatabase(t, driverID)
	creator := create.New(manager, tripRepository.New(pool, queryTimeout), observer{})
	uc := create.NewCommand(creator, processedcommand.New(queryTimeout))
	userID := domainTrip.UserID(uuid.New())
	commandID := uuid.New()
	ctx := t.Context()
	execute := func(id uuid.UUID) (bool, error) {
		return uc.ExecuteCommand(ctx, id, userID, driverID, domainTrip.Coordinates{}, domainTrip.Coordinates{}, 1450)
	}

	start := make(chan struct{})
	var group sync.WaitGroup
	var results [2]struct {
		duplicate bool
		err       error
	}
	for i := range results {
		group.Go(func() {
			<-start
			results[i].duplicate, results[i].err = execute(commandID)
		})
	}
	close(start)
	group.Wait()

	for _, result := range results {
		if result.err != nil {
			t.Fatalf("ExecuteCommand() error = %v", result.err)
		}
	}
	if results[0].duplicate == results[1].duplicate {
		t.Fatalf("expected one created and one duplicate, got %+v", results)
	}
	var count int
	const query = `SELECT count(*) FROM processed_commands c
		JOIN trips t ON t.id = c.trip_id
		JOIN trip_status_history h ON h.trip_id = t.id
		WHERE c.command_id = $1 AND t.driver_id = $2 AND h.to_status = 'active'`
	if err := pool.QueryRow(ctx, query, commandID, uuid.UUID(driverID)).Scan(&count); err != nil || count != 1 {
		t.Fatalf("saved command, trip and history: got %d rows, err = %v", count, err)
	}

	conflictID := uuid.New()
	if duplicate, err := execute(conflictID); !errors.Is(err, domainTrip.ErrDriverBusy) || duplicate {
		t.Fatalf("new command for busy driver = (%t, %v), want false and ErrDriverBusy", duplicate, err)
	}
	assertUnprocessed(t, pool, conflictID)
}

// Провоцируем нарушение CHECK при записи истории после успешных INSERT команды и поездки.
type invalidHistory struct{ *tripRepository.Repository }

func (r invalidHistory) SaveHistory(ctx context.Context, tripID domainTrip.ID, from *domainTrip.Status, _ domainTrip.Status, reason string) error {
	return r.Repository.SaveHistory(ctx, tripID, from, "invalid", reason)
}

func TestCommandHistoryRollback(t *testing.T) {
	driverID := domainTrip.DriverID(uuid.New())
	pool, manager := openDatabase(t, driverID)
	trips := invalidHistory{tripRepository.New(pool, queryTimeout)}
	uc := create.NewCommand(create.New(manager, trips, observer{}), processedcommand.New(queryTimeout))
	commandID := uuid.New()
	ctx := t.Context()
	_, err := uc.ExecuteCommand(ctx, commandID, domainTrip.UserID(uuid.New()), driverID, domainTrip.Coordinates{}, domainTrip.Coordinates{}, 1450)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23514" || pgErr.TableName != "trip_status_history" {
		t.Fatalf("ExecuteCommand() error = %v, want history constraint violation", err)
	}
	assertUnprocessed(t, pool, commandID)
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id = $1", uuid.UUID(driverID)).Scan(&count); err != nil || count != 0 {
		t.Fatalf("trips after rollback = %d, err = %v", count, err)
	}
}

func assertUnprocessed(t *testing.T, pool *pgxpool.Pool, commandID uuid.UUID) {
	t.Helper()
	var count int
	const query = "SELECT count(*) FROM processed_commands WHERE command_id = $1"
	if err := pool.QueryRow(t.Context(), query, commandID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("processed commands after rollback = %d, err = %v", count, err)
	}
}

func openDatabase(t *testing.T, driverID domainTrip.DriverID) (*pgxpool.Pool, *transaction.Manager) {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)
		defer cancel()
		if _, err := pool.Exec(ctx, "DELETE FROM trips WHERE driver_id = $1", uuid.UUID(driverID)); err != nil {
			t.Errorf("clean up test trips: %v", err)
		}
	})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return pool, transaction.New(logger, pool, queryTimeout)
}
