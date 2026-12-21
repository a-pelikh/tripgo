package position

import (
	"context"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

func (r *Repository) ListByTripID(ctx context.Context, tripID domainTrip.ID) ([]domainTrip.Position, error) {
	return r.ListFiltered(ctx, tripID, domainTrip.PositionFilter{})
}

func (r *Repository) ListFiltered(ctx context.Context, tripID domainTrip.ID, filter domainTrip.PositionFilter) ([]domainTrip.Position, error) {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()

	builder := sq.Select("id", "latitude", "longitude", "recorded_at").
		From("trip_positions").
		Where(sq.Eq{"trip_id": uuid.UUID(tripID)}).
		OrderBy("recorded_at", "id")
	if filter.From != nil {
		builder = builder.Where(sq.GtOrEq{"recorded_at": *filter.From})
	}
	if filter.To != nil {
		builder = builder.Where(sq.LtOrEq{"recorded_at": *filter.To})
	}
	if filter.Limit > 0 {
		builder = builder.Limit(uint64(filter.Limit))
	}
	query, args, err := builder.PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return nil, fmt.Errorf("build list trip positions: %w", err)
	}
	rows, err := r.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list trip positions: %w", err)
	}
	defer rows.Close()

	var positions []domainTrip.Position
	for rows.Next() {
		var (
			id                  int64
			latitude, longitude float64
			recordedAt          time.Time
		)
		if err := rows.Scan(&id, &latitude, &longitude, &recordedAt); err != nil {
			return nil, fmt.Errorf("read trip position: %w", err)
		}
		coordinates, err := domainTrip.NewCoordinates(latitude, longitude)
		if err != nil {
			return nil, fmt.Errorf("restore coordinates: %w", err)
		}
		positions = append(positions, domainTrip.Position{
			ID: id, TripID: tripID, Coordinates: coordinates, RecordedAt: recordedAt,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list trip positions: %w", err)
	}
	if len(positions) == 0 {
		return positions, r.checkTripExists(ctx, tripID)
	}
	return positions, nil
}

func (r *Repository) checkTripExists(ctx context.Context, tripID domainTrip.ID) error {
	query, args, err := sq.Select().Column("EXISTS (SELECT 1 FROM trips WHERE id = ?)", uuid.UUID(tripID)).
		PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return fmt.Errorf("build check trip exists: %w", err)
	}
	var exists bool
	if err := r.queryRow(ctx, query, args...).Scan(&exists); err != nil {
		return fmt.Errorf("check trip exists: %w", err)
	}
	if !exists {
		return domainTrip.ErrTripNotFound
	}
	return nil
}
