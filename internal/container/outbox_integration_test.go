//go:build integration

package container

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/a-pelikh/tripgo/api"
	"github.com/a-pelikh/tripgo/internal/config"
	"github.com/a-pelikh/tripgo/internal/domain/outbox"
	"github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/infra/postgres/transaction"
	outboxRepository "github.com/a-pelikh/tripgo/internal/repository/outbox"
	outboxWorker "github.com/a-pelikh/tripgo/internal/worker/outbox"
)

func TestOutboxBrokerRecovery(t *testing.T) {
	cfg, pool := isolatedOutbox(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	offline := cfg
	offline.Kafka.Brokers = []string{"127.0.0.1:1"}
	offline.Retry.MaxAttempts = 1
	app := newOutboxApp(t, offline)

	var created api.Trip
	requestJSON(t, app.Server.Handler, http.MethodPost, "/api/v1/trips", api.CreateTripJSONRequestBody{
		UserId: uuid.New(), DriverId: uuid.New(), Price: 100,
		StartPoint: api.Coordinates{Latitude: 59, Longitude: 30},
		EndPoint:   api.Coordinates{Latitude: 60, Longitude: 31},
	}, http.StatusCreated, &created)
	id := created.Id.String()
	cleanupTransportTrip(t, app, id)
	requestJSON(t, app.Server.Handler, http.MethodPost, "/api/v1/trips/"+id+"/finish", nil, http.StatusOK, nil)

	// До первой попытки отправки xmin указывает на транзакцию завершения
	// для всех трёх версий строк, видимых из отдельного соединения.
	const completion = `SELECT e.id FROM trips t
		JOIN trip_status_history h ON h.trip_id = t.id AND h.to_status = 'completed'
		JOIN outbox_events e ON e.aggregate_id = t.id AND e.aggregate_type = 'trip'
		WHERE t.id = $1 AND t.status = 'completed' AND t.finished_at IS NOT NULL
		  AND t.xmin = h.xmin AND t.xmin = e.xmin AND e.event_type = 'trip.completed'
		  AND e.payload->>'event_id' = e.id::text AND e.payload->>'trip_id' = t.id::text
		  AND e.published_at IS NULL AND e.attempts = 0`
	var eventID uuid.UUID
	if err := pool.QueryRow(ctx, completion, created.Id).Scan(&eventID); err != nil {
		t.Fatalf("trip, history and event should commit together: %v", err)
	}
	if err := app.Outbox.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	// Делаем повтор доступным сразу, только если первая неудача сохранена.
	const retryNow = `UPDATE outbox_events SET next_attempt_at = now()
		WHERE id = $1 AND published_at IS NULL AND attempts = 1
		  AND last_error <> '' AND next_attempt_at > created_at`
	tag, err := pool.Exec(ctx, retryNow, eventID)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("expected one deferred event after broker failure: %v, %v", tag, err)
	}

	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Kafka.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	offsets, err := kadm.NewClient(client).ListEndOffsets(ctx, cfg.Kafka.EventsTopic)
	if err != nil {
		t.Fatal(err)
	}
	if err := offsets.Error(); err != nil {
		t.Fatal(err)
	}
	client.AddConsumePartitions(offsets.KOffsets())
	recovered := newOutboxApp(t, cfg)
	if err := recovered.Outbox.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	const published = "SELECT published_at IS NOT NULL AND last_error IS NULL FROM outbox_events WHERE id = $1"
	var delivered bool
	if err := pool.QueryRow(ctx, published, eventID).Scan(&delivered); err != nil || !delivered {
		t.Fatalf("event after recovery: delivered = %t, err = %v", delivered, err)
	}
	if got := checkCompletionEvent(t, ctx, client, cfg.Kafka.EventsTopic, id); got != eventID.String() {
		t.Fatalf("Kafka event_id = %s, want %s from outbox", got, eventID)
	}
}

type blockingProducer struct {
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
}

func (p *blockingProducer) Publish(ctx context.Context, _ outbox.Event) error {
	if p.calls.Add(1) > 1 {
		return errors.New("duplicate publication")
	}
	close(p.started)
	select {
	case <-p.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestOutboxCompetingPublishers(t *testing.T) {
	cfg, pool := isolatedOutbox(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	log := slog.New(slog.DiscardHandler)
	tx := transaction.New(log, pool, cfg.DB.QueryTimeout)
	repo := outboxRepository.New(pool, cfg.DB.QueryTimeout)
	if err := tx.Do(ctx, func(ctx context.Context) error {
		return repo.Enqueue(ctx, outbox.Event{
			ID: uuid.New(), TripID: trip.ID(uuid.New()), Type: "trip.completed", Payload: []byte("{}"),
		})
	}); err != nil {
		t.Fatal(err)
	}
	producer := &blockingProducer{started: make(chan struct{}), release: make(chan struct{})}
	replica := func() *outboxWorker.Publisher {
		publisher, err := outboxWorker.New(cfg.Outbox, cfg.Retry, tx, repo, producer, log, noop.Meter{})
		if err != nil {
			t.Fatal(err)
		}
		return publisher
	}
	first, second := replica(), replica()
	done := make(chan error, 1)
	go func() { done <- first.Poll(ctx) }()
	select {
	case err := <-done:
		t.Fatalf("first replica finished without publishing: %v", err)
	case <-producer.started:
	}
	// Пока первая реплика ждёт ответа брокера, вторая должна пропустить запись.
	err := second.Poll(ctx)
	close(producer.release)
	if err := errors.Join(err, <-done); err != nil {
		t.Fatal(err)
	}
	if calls := producer.calls.Load(); calls != 1 {
		t.Fatalf("Publish called %d times, want one", calls)
	}
	if count, err := repo.Pending(ctx); err != nil || count != 0 {
		t.Fatalf("pending after publication = %d, err = %v", count, err)
	}
}

func newOutboxApp(t *testing.T, cfg config.Config) *Container {
	t.Helper()
	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := app.Close(ctx); err != nil {
			t.Errorf("close container: %v", err)
		}
	})
	return app
}

func isolatedOutbox(t *testing.T) (config.Config, *pgxpool.Pool) {
	t.Helper()
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	// Подменяем только очередь. Publisher не должен забрать события из public.
	schema := pgx.Identifier{"outbox_test_" + uuid.NewString()}.Sanitize()
	dsn, err := url.Parse(cfg.DB.URL)
	if err != nil {
		t.Fatal(err)
	}
	params := dsn.Query()
	params.Set("search_path", schema+",public")
	dsn.RawQuery = params.Encode()
	cfg.DB.URL = dsn.String()
	pool, err := pgxpool.New(t.Context(), cfg.DB.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), cfg.DB.QueryTimeout)
		defer cancel()
		if _, err := pool.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("clean up test outbox: %v", err)
		}
	})
	if _, err := pool.Exec(t.Context(), "CREATE TABLE "+schema+".outbox_events (LIKE public.outbox_events INCLUDING ALL)"); err != nil {
		t.Fatal(err)
	}
	return cfg, pool
}
