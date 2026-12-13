package position

import (
	"context"
	"errors"
	"fmt"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/infra/postgres/transaction"
)

func (r *Repository) Save(ctx context.Context, point domainTrip.Position) (domainTrip.Position, error) {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	if tx, ok := transaction.FromContext(ctx); ok {
		return saveInTx(ctx, tx, point)
	}

	var saved domainTrip.Position
	err := pgx.BeginTxFunc(ctx, r.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		var err error
		saved, err = saveInTx(ctx, tx, point)
		return err
	})
	if err != nil {
		return domainTrip.Position{}, fmt.Errorf("save position: %w", err)
	}
	return saved, nil
}

func saveInTx(ctx context.Context, tx pgx.Tx, point domainTrip.Position) (domainTrip.Position, error) {
	if err := lockActiveTrip(ctx, tx, point.TripID); err != nil {
		return domainTrip.Position{}, err
	}

	query, args, err := sq.Insert("trip_positions").
		Columns("trip_id", "latitude", "longitude", "recorded_at").
		Values(uuid.UUID(point.TripID), point.Coordinates.Latitude(), point.Coordinates.Longitude(), point.RecordedAt).
		Suffix("RETURNING id, recorded_at").
		PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return domainTrip.Position{}, fmt.Errorf("build insert position: %w", err)
	}
	if err := tx.QueryRow(ctx, query, args...).Scan(&point.ID, &point.RecordedAt); err != nil {
		return domainTrip.Position{}, fmt.Errorf("insert trip position: %w", err)
	}
	if err := updateLastPositionAt(ctx, tx, point); err != nil {
		return domainTrip.Position{}, err
	}
	return point, nil
}

func lockActiveTrip(ctx context.Context, tx pgx.Tx, tripID domainTrip.ID) error {
	query, args, err := sq.Select("status").From("trips").
		Where(sq.Eq{"id": uuid.UUID(tripID)}).Suffix("FOR UPDATE").
		PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return fmt.Errorf("build lock trip: %w", err)
	}
	var status domainTrip.Status
	err = tx.QueryRow(ctx, query, args...).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return domainTrip.ErrTripNotFound
	}
	if err != nil {
		return fmt.Errorf("lock trip: %w", err)
	}
	if status == domainTrip.StatusCompleted {
		return domainTrip.ErrTripCompleted
	}
	return nil
}

func updateLastPositionAt(ctx context.Context, tx pgx.Tx, point domainTrip.Position) error {
	query, args, err := sq.Update("trips").
		Set("last_position_at", sq.Expr("GREATEST(last_position_at, ?)", point.RecordedAt)).
		Set("updated_at", sq.Expr("clock_timestamp()")).
		Where(sq.Eq{"id": uuid.UUID(point.TripID)}).
		PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return fmt.Errorf("build update last position time: %w", err)
	}
	if _, err := tx.Exec(ctx, query, args...); err != nil {
		return fmt.Errorf("update last position time: %w", err)
	}
	return nil
}
