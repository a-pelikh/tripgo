//go:build integration

package outbox_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	domainOutbox "github.com/a-pelikh/tripgo/internal/domain/outbox"
	"github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/infra/postgres/transaction"
	"github.com/a-pelikh/tripgo/internal/repository/outbox"
)

const queryTimeout = 5 * time.Second

func TestEnqueueRollback(t *testing.T) {
	_, manager, repo := openDatabase(t)
	rollback := errors.New("abort trip completion")
	err := manager.Do(t.Context(), func(ctx context.Context) error {
		if err := repo.Enqueue(ctx, newEvent()); err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatalf("Do() = %v, want rollback", err)
	}
	checkPending(t, repo, 0)
}

func TestLockBatchSkipsLockedTripsAndPreservesOrder(t *testing.T) {
	pool, manager, repo := openDatabase(t)
	first, next, other := newEvent(), newEvent(), newEvent()
	next.TripID = first.TripID
	first.TraceContext = map[string]string{"traceparent": "test-trace"}
	// Одинаковый created_at и обратный порядок UUID. Порядок задаёт sequence.
	first.ID[0], next.ID[0], other.ID[0] = 3, 2, 1
	if err := manager.Do(t.Context(), func(ctx context.Context) error {
		for _, event := range []domainOutbox.Event{first, next, other} {
			if err := repo.Enqueue(ctx, event); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	checkPending(t, repo, 3)

	err := manager.Do(t.Context(), func(ctx context.Context) error {
		if err := checkBatch(ctx, repo, 1, first); err != nil {
			return err
		}
		// Исходный контекст начинает независимую транзакцию на втором
		// соединении, пока первая реплика удерживает блокировку.
		if err := manager.Do(t.Context(), func(secondCtx context.Context) error {
			if err := checkBatch(secondCtx, repo, 10, other); err != nil {
				return err
			}
			return repo.MarkPublished(secondCtx, other.ID)
		}); err != nil {
			return err
		}
		return repo.MarkFailed(ctx, first.ID, "broker unavailable", time.Hour)
	})
	if err != nil {
		t.Fatal(err)
	}
	checkPending(t, repo, 2)
	var delayed bool
	const checkFailure = `SELECT attempts = 1 AND last_error = 'broker unavailable'
		AND next_attempt_at >= created_at + INTERVAL '1 hour' AND published_at IS NULL
		FROM outbox_events WHERE id = $1`
	if err := pool.QueryRow(t.Context(), checkFailure, first.ID).Scan(&delayed); err != nil || !delayed {
		t.Fatalf("first event was not deferred: delayed = %t, err = %v", delayed, err)
	}
	if err := manager.Do(t.Context(), func(ctx context.Context) error {
		batch, err := repo.LockBatch(ctx, 10)
		if len(batch) != 0 {
			return fmt.Errorf("deferred trip returned %d events", len(batch))
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// Делаем повтор доступным, не дожидаясь реального истечения backoff.
	if _, err := pool.Exec(t.Context(), "UPDATE outbox_events SET next_attempt_at = now() WHERE id = $1", first.ID); err != nil {
		t.Fatal(err)
	}
	first.Attempts++
	for _, event := range []domainOutbox.Event{first, next} {
		if err := manager.Do(t.Context(), func(ctx context.Context) error {
			if err := checkBatch(ctx, repo, 10, event); err != nil {
				return err
			}
			return repo.MarkPublished(ctx, event.ID)
		}); err != nil {
			t.Fatal(err)
		}
	}
	checkPending(t, repo, 0)
}

func checkBatch(ctx context.Context, repo *outbox.Repository, limit int, want domainOutbox.Event) error {
	got, err := repo.LockBatch(ctx, limit)
	if err != nil {
		return err
	}
	if len(got) != 1 {
		return fmt.Errorf("LockBatch returned %d events, want one", len(got))
	}
	event := got[0]
	if event.ID != want.ID || event.TripID != want.TripID || event.Type != want.Type ||
		event.Attempts != want.Attempts || event.CreatedAt.IsZero() ||
		!bytes.Equal(event.Payload, want.Payload) || !maps.Equal(event.TraceContext, want.TraceContext) {
		return fmt.Errorf("event = %+v, want %+v", event, want)
	}
	return nil
}

func checkPending(t *testing.T, repo *outbox.Repository, want int64) {
	t.Helper()
	if count, err := repo.Pending(t.Context()); err != nil || count != want {
		t.Fatalf("Pending() = (%d, %v), want %d", count, err, want)
	}
}

func newEvent() domainOutbox.Event {
	return domainOutbox.Event{
		ID:      uuid.New(),
		TripID:  trip.ID(uuid.New()),
		Type:    "trip.completed",
		Payload: []byte("{}"),
	}
}

func openDatabase(t *testing.T) (*pgxpool.Pool, *transaction.Manager, *outbox.Repository) {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	// Две реплики видят одну очередь, изолированную от остальных тестов и сервиса.
	schema := pgx.Identifier{"outbox_test_" + uuid.NewString()}.Sanitize()
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)
		defer cancel()
		if _, err := pool.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("clean up outbox schema: %v", err)
		}
	})
	if _, err := pool.Exec(t.Context(), "CREATE TABLE outbox_events (LIKE public.outbox_events INCLUDING ALL)"); err != nil {
		t.Fatal(err)
	}
	manager := transaction.New(slog.New(slog.DiscardHandler), pool, queryTimeout)
	return pool, manager, outbox.New(pool, queryTimeout)
}
