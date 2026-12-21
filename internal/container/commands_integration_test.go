//go:build integration

package container

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/a-pelikh/tripgo/internal/infra/kafka"
)

func TestTripCommandsKafka(t *testing.T) {
	cfg, _ := isolatedOutbox(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cfg.Kafka.Group += "-test-" + uuid.NewString()
	client, admin := prepareCommandTopics(t, ctx, cfg.Kafka)
	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}

	driverID, userID, commandID := uuid.New(), uuid.New(), uuid.New()
	runCtx, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { app.Consume(runCtx, ctx) })
	defer func() {
		stop()
		wg.Wait()
		closeCtx, done := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer done()
		if _, err := app.pool.Exec(closeCtx, "DELETE FROM trips WHERE driver_id = $1", driverID); err != nil {
			t.Errorf("clean up test trip: %v", err)
		}
		if err := app.Close(closeCtx); err != nil {
			t.Errorf("close app: %v", err)
		}
	}()

	command := func(id uuid.UUID) string {
		return fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,"price":1450,
			"start_point":{"latitude":59.93,"longitude":30.33},"end_point":{"latitude":60,"longitude":31},
			"issued_at":%q}`, id.String(), userID.String(), driverID.String(), time.Now().UTC().Format(time.RFC3339))
	}
	record := func(value string) *kgo.Record {
		return &kgo.Record{
			Topic: cfg.Kafka.CommandsTopic, Key: []byte(driverID.String()), Value: []byte(value),
			Headers: []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}},
		}
	}
	valid, conflict := command(commandID), command(uuid.New())
	last := record(conflict)
	records := []*kgo.Record{record("{"), record(valid), record(valid), last}
	if err := publishCommands(ctx, client, records); err != nil {
		t.Fatal(err)
	}
	waitForCommandCommit(t, ctx, admin, cfg.Kafka.Group, last)

	const query = `SELECT count(*), count(*) FILTER (WHERE c.command_id = $2)
		FROM trips t LEFT JOIN processed_commands c ON c.trip_id = t.id WHERE t.driver_id = $1`
	var trips, matches int
	if err := app.pool.QueryRow(ctx, query, driverID, commandID).Scan(&trips, &matches); err != nil {
		t.Fatal(err)
	}
	if trips != 1 || matches != 1 {
		t.Fatalf("got %d trips and %d matching commands, want one of each", trips, matches)
	}
	checkCommandDLQ(t, ctx, client, driverID.String(), conflict)
	var id uuid.UUID
	if err := app.pool.QueryRow(ctx, "SELECT trip_id FROM processed_commands WHERE command_id = $1", commandID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	requestJSON(t, app.Server.Handler, http.MethodPost, "/api/v1/trips/"+id.String()+"/finish", nil, http.StatusOK, nil)
	if err := app.Outbox.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	checkCompletionEvent(t, ctx, client, cfg.Kafka.EventsTopic, id.String())
}

func publishCommands(ctx context.Context, client *kgo.Client, records []*kgo.Record) error {
	ctx, span := otel.Tracer("tripgo/integration").Start(ctx, "publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("messaging.destination.name", records[0].Topic)))
	defer span.End()
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	for _, record := range records {
		for key, value := range carrier {
			record.Headers = append(record.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
		}
	}
	return client.ProduceSync(ctx, records...).FirstErr()
}

// Отдельная группа читает только новые команды. DLQ и события читаем с текущих концов партиций.
func prepareCommandTopics(t *testing.T, ctx context.Context, cfg kafka.Config) (*kgo.Client, *kadm.Client) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	admin := kadm.NewClient(client)
	end, err := admin.ListEndOffsets(ctx, cfg.CommandsTopic, cfg.DLQTopic, cfg.EventsTopic)
	if err != nil {
		t.Fatal(err)
	}
	if err := end.Error(); err != nil {
		t.Fatal(err)
	}
	if len(end[cfg.CommandsTopic]) == 0 || len(end[cfg.DLQTopic]) == 0 {
		t.Fatal("expected command and DLQ topics with partitions")
	}
	client.AddConsumePartitions(kadm.ListedOffsets{cfg.DLQTopic: end[cfg.DLQTopic], cfg.EventsTopic: end[cfg.EventsTopic]}.KOffsets())
	delete(end, cfg.DLQTopic)
	delete(end, cfg.EventsTopic)
	if err := admin.CommitAllOffsets(ctx, cfg.Group, end.Offsets()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.DeleteGroup(closeCtx, cfg.Group); err != nil {
			t.Errorf("delete test group: %v", err)
		}
	})
	return client, admin
}

func waitForCommandCommit(t *testing.T, ctx context.Context, admin *kadm.Client, group string, last *kgo.Record) {
	t.Helper()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		offsets, err := admin.FetchOffsets(ctx, group)
		if err != nil {
			t.Fatal(err)
		}
		offset, ok := offsets.Lookup(last.Topic, last.Partition)
		if offset.Err != nil {
			t.Fatal(offset.Err)
		}
		if ok && offset.At > last.Offset {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("committed offset %d, want at least %d: %v", offset.At, last.Offset+1, ctx.Err())
		case <-tick.C:
		}
	}
}

func checkCommandDLQ(t *testing.T, ctx context.Context, client *kgo.Client, key, conflict string) {
	t.Helper()
	want := map[string]string{"{": "decode_error", conflict: "driver_busy"}
	for len(want) != 0 {
		fetches := client.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatalf("waiting for DLQ records %v: %v", want, err)
		}
		for _, record := range fetches.Records() {
			if string(record.Key) != key {
				continue
			}
			var reason string
			for _, header := range record.Headers {
				if header.Key == "dlq.reason" {
					reason = string(header.Value)
				}
			}
			if reason == "" || reason != want[string(record.Value)] {
				t.Fatalf("unexpected DLQ message %s with reason %q", record.Value, reason)
			}
			delete(want, string(record.Value))
		}
	}
}

func checkCompletionEvent(t *testing.T, ctx context.Context, client *kgo.Client, topic, id string) string {
	t.Helper()
	for {
		fetches := client.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatal(err)
		}
		for _, record := range fetches.Records() {
			if record.Topic != topic || string(record.Key) != id {
				continue
			}
			var body struct {
				ID     string `json:"event_id"`
				TripID string `json:"trip_id"`
			}
			if err := json.Unmarshal(record.Value, &body); err != nil {
				t.Fatal(err)
			}
			headers := make(map[string]string)
			for _, header := range record.Headers {
				headers[header.Key] = string(header.Value)
			}
			if body.TripID != id || uuid.Validate(body.ID) != nil || headers["event_id"] != body.ID ||
				headers["event_type"] != "trip.completed" || headers["traceparent"] == "" {
				t.Fatalf("unexpected completion event: %s, %v", record.Value, headers)
			}
			return body.ID
		}
	}
}
