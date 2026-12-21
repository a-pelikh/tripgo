//go:build integration

package position

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/infra/postgres/transaction"
)

func TestStaleTripsPaginationAndIndex(t *testing.T) {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	manager := transaction.New(slog.New(slog.NewTextHandler(io.Discard, nil)), pool, 5*time.Second)
	repo := New(pool, 5*time.Second)
	tick := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	err = manager.Do(ctx, func(ctx context.Context) error {
		tx, _ := transaction.FromContext(ctx)
		if err := seedScanTrips(ctx, tx, tick); err != nil {
			return err
		}
		var after *domainTrip.StaleTrip
		for page, size := range []int{100, 100, 50} {
			batch, err := repo.ListStale(ctx, tick, time.Minute, after, 100)
			if err != nil {
				return err
			}
			if len(batch) != size {
				return fmt.Errorf("page %d has %d trips, want %d", page, len(batch), size)
			}
			for i, trip := range batch {
				want := fmt.Sprintf("00000000-0000-0000-0000-%012d", page*100+i+1)
				if uuid.UUID(trip.ID).String() != want || !trip.SilentSince.Equal(tick.Add(-2*time.Minute)) {
					return fmt.Errorf("unexpected stale trip %+v, want %s", trip, want)
				}
			}
			after = &batch[len(batch)-1]
			if page == 0 {
				if err := checkScanPlan(ctx, tx, tick, after, t); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func seedScanTrips(ctx context.Context, tx pgx.Tx, tick time.Time) error {
	// Копируем схему вместе с индексами. Тестовые строки видны только в этом соединении.
	if _, err := tx.Exec(ctx, "CREATE TEMP TABLE trips (LIKE public.trips INCLUDING ALL) ON COMMIT DROP"); err != nil {
		return err
	}
	const seed = `INSERT INTO trips (id, user_id, driver_id, start_latitude, start_longitude, end_latitude, end_longitude,
		price, status, started_at, last_position_at, finished_at)
	SELECT lpad(n::text, 32, '0')::uuid, gen_random_uuid(), gen_random_uuid(), 0, 0, 0, 0,
		100, CASE WHEN n = 251 THEN 'completed' ELSE 'active' END,
		$1::timestamptz - interval '2 minutes',
		CASE WHEN n <= 125 OR n = 251 THEN NULL
		     WHEN n <= 250 THEN $1::timestamptz - interval '2 minutes'
		     WHEN n = 252 THEN $1::timestamptz - interval '1 minute'
		     ELSE $1::timestamptz END,
		CASE WHEN n = 251 THEN $1::timestamptz END
	FROM generate_series(1, 5000) n`
	if _, err := tx.Exec(ctx, seed, tick); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, "ANALYZE pg_temp.trips")
	return err
}

func checkScanPlan(ctx context.Context, tx pgx.Tx, tick time.Time, after *domainTrip.StaleTrip, t *testing.T) error {
	query, args, err := staleQuery(tick, time.Minute, after, 100).ToSql()
	if err != nil {
		return err
	}
	rows, err := tx.Query(ctx, "EXPLAIN (ANALYZE) "+query, args...)
	if err != nil {
		return err
	}
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	plan := strings.Join(lines, "\n")
	t.Logf("5000 trips, second page:\n%s", plan)
	if !strings.Contains(plan, "Index Scan") || !strings.Contains(plan, "Index Cond:") || strings.Contains(plan, "Seq Scan") {
		return fmt.Errorf("unexpected continuation plan:\n%s", plan)
	}
	return nil
}
