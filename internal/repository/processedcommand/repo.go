package processedcommand

import (
	"context"
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/infra/postgres/transaction"
)

type Repository struct {
	queryTimeout time.Duration
}

func New(queryTimeout time.Duration) *Repository {
	return &Repository{queryTimeout: queryTimeout}
}

func (r *Repository) TryInsert(ctx context.Context, commandID uuid.UUID, tripID domainTrip.ID) (bool, error) {
	tx, ok := transaction.FromContext(ctx)
	if !ok {
		return false, errors.New("insert processed command requires a transaction")
	}
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()

	query, args, err := sq.Insert("processed_commands").
		Columns("command_id", "trip_id").
		Values(commandID, uuid.UUID(tripID)).
		Suffix("ON CONFLICT (command_id) DO NOTHING").
		PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return false, fmt.Errorf("build insert processed command: %w", err)
	}
	tag, err := tx.Exec(ctx, query, args...)
	if err != nil {
		return false, fmt.Errorf("insert processed command: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
