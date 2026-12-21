package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	domainOutbox "github.com/a-pelikh/tripgo/internal/domain/outbox"
	"github.com/a-pelikh/tripgo/internal/infra/postgres/transaction"
)

const aggregateType = "trip"

type Repository struct {
	pool         *pgxpool.Pool
	queryTimeout time.Duration
}

func New(pool *pgxpool.Pool, queryTimeout time.Duration) *Repository {
	return &Repository{pool: pool, queryTimeout: queryTimeout}
}

func (r *Repository) Enqueue(ctx context.Context, event domainOutbox.Event) error {
	if event.TraceContext == nil {
		event.TraceContext = map[string]string{}
	}
	query := sq.Insert("outbox_events").
		Columns("id", "aggregate_type", "aggregate_id", "event_type", "payload", "trace_context").
		Values(event.ID, aggregateType, uuid.UUID(event.TripID), event.Type, event.Payload, event.TraceContext).
		PlaceholderFormat(sq.Dollar)
	return r.exec(ctx, "enqueue outbox event", query)
}

func (r *Repository) LockBatch(ctx context.Context, limit int) ([]domainOutbox.Event, error) {
	tx, ok := transaction.FromContext(ctx)
	if !ok {
		return nil, errors.New("lock outbox batch requires a transaction")
	}
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()

	// Даже отложенное или заблокированное другой репликой событие
	// должно удерживать следующие события этой поездки.
	earlier := sq.Select("1").From("outbox_events AS prev").
		Where("prev.aggregate_type = e.aggregate_type").
		Where("prev.aggregate_id = e.aggregate_id").
		Where("prev.sequence < e.sequence").
		Where("prev.published_at IS NULL")
	query, args, err := sq.Select("e.id", "e.aggregate_id", "e.event_type", "e.payload",
		"e.trace_context", "e.created_at", "e.attempts").
		From("outbox_events AS e").
		Where(sq.Eq{"e.aggregate_type": aggregateType, "e.published_at": nil}).
		Where("e.next_attempt_at <= statement_timestamp()").
		Where(sq.Expr("NOT EXISTS (?)", earlier)).
		OrderBy("e.next_attempt_at", "e.created_at", "e.sequence").
		Suffix("LIMIT ? FOR UPDATE SKIP LOCKED", limit).
		PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return nil, fmt.Errorf("build lock outbox batch: %w", err)
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("lock outbox batch: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[domainOutbox.Event])
}

func (r *Repository) MarkPublished(ctx context.Context, id uuid.UUID) error {
	query := updatePending(id).
		Set("published_at", sq.Expr("clock_timestamp()")).
		Set("last_error", nil)
	return r.exec(ctx, "mark outbox event published", query)
}

func (r *Repository) MarkFailed(ctx context.Context, id uuid.UUID, reason string, delay time.Duration) error {
	query := updatePending(id).
		Set("attempts", sq.Expr("attempts + 1")).
		Set("last_error", reason).
		Set("next_attempt_at", sq.Expr("clock_timestamp() + ?::interval", delay))
	return r.exec(ctx, "mark outbox event failed", query)
}

func updatePending(id uuid.UUID) sq.UpdateBuilder {
	return sq.Update("outbox_events").
		Where(sq.Eq{"id": id, "aggregate_type": aggregateType, "published_at": nil}).
		PlaceholderFormat(sq.Dollar)
}

func (r *Repository) exec(ctx context.Context, op string, builder sq.Sqlizer) error {
	tx, ok := transaction.FromContext(ctx)
	if !ok {
		return fmt.Errorf("%s requires a transaction", op)
	}
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	query, args, err := builder.ToSql()
	if err != nil {
		return fmt.Errorf("build %s: %w", op, err)
	}
	tag, err := tx.Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%s: expected one row, got %d", op, tag.RowsAffected())
	}
	return nil
}

func (r *Repository) Pending(ctx context.Context) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	query, args, err := sq.Select("count(*)").From("outbox_events").
		Where(sq.Eq{"aggregate_type": aggregateType, "published_at": nil}).
		PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return 0, fmt.Errorf("build count pending events: %w", err)
	}
	var count int64
	if err := r.pool.QueryRow(ctx, query, args...).Scan(&count); err != nil {
		return 0, fmt.Errorf("count pending events: %w", err)
	}
	return count, nil
}
