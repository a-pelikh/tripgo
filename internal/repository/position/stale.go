package position

import (
	"context"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

const lastActivity = "COALESCE(last_position_at, started_at)"

func (r *Repository) ListStale(ctx context.Context, tick time.Time, staleAfter time.Duration, after *domainTrip.StaleTrip, limit int) ([]domainTrip.StaleTrip, error) {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	query, args, err := staleQuery(tick, staleAfter, after, limit).ToSql()
	if err != nil {
		return nil, fmt.Errorf("build stale trips query: %w", err)
	}
	rows, err := r.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("select stale trips: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[domainTrip.StaleTrip])
}

func staleQuery(tick time.Time, staleAfter time.Duration, after *domainTrip.StaleTrip, limit int) sq.SelectBuilder {
	q := sq.Select("id", "driver_id", lastActivity, "updated_at").From("trips").
		Where("status = 'active'").
		Where(lastActivity+" < (?::timestamptz - ?::interval)", tick, staleAfter)
	if after != nil {
		// Несколько поездок могут молчать одинаково долго. ID однозначно задаёт продолжение.
		q = q.Where("("+lastActivity+", id) > (?, ?)", after.SilentSince, uuid.UUID(after.ID))
	}
	return q.OrderBy(lastActivity, "id").Suffix("LIMIT ?", limit).PlaceholderFormat(sq.Dollar)
}

func (r *Repository) NeedsPosition(ctx context.Context, candidate domainTrip.StaleTrip) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	query, args, err := sq.Select().Column(`EXISTS (
		SELECT 1 FROM trips WHERE id = ? AND driver_id = ? AND status = 'active'
		AND updated_at = ?
	)`, uuid.UUID(candidate.ID), uuid.UUID(candidate.DriverID), candidate.UpdatedAt).PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return false, fmt.Errorf("build position check: %w", err)
	}
	var needed bool
	if err := r.queryRow(ctx, query, args...).Scan(&needed); err != nil {
		return false, fmt.Errorf("check trip before push: %w", err)
	}
	return needed, nil
}
