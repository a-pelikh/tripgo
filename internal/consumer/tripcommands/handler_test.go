package tripcommands_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"maps"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/mock/gomock"

	"github.com/a-pelikh/tripgo/internal/consumer/tripcommands"
	"github.com/a-pelikh/tripgo/internal/domain/trip"
)

const (
	topic     = "trip.commands.v1"
	dlqTopic  = "trip.commands.v1.dlq"
	commandID = "3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73"
	userID    = "5cb72c04-7650-45c9-a79b-bcdba0631e0c"
	driverID  = "8860b315-ec86-42eb-a17c-7c163d721ff5"
	body      = `{
		"command_id": "` + commandID + `",
		"user_id": "` + userID + `",
		"driver_id": "` + driverID + `",
		"start_point": {"latitude": 0, "longitude": 0},
		"end_point": {"latitude": 59.929, "longitude": 30.3626},
		"price": 0,
		"issued_at": "2026-08-24T12:00:00Z",
		"future_field": true
	}`
)

func newHandler(t *testing.T, meter metric.Meter) (*tripcommands.Handler, *MockuseCase, *Mockproducer) {
	t.Helper()
	ctrl := gomock.NewController(t)
	uc, dlq := NewMockuseCase(ctrl), NewMockproducer(ctrl)
	handler, err := tripcommands.New(uc, dlq, dlqTopic, slog.New(slog.DiscardHandler), meter)
	if err != nil {
		t.Fatal(err)
	}
	return handler, uc, dlq
}

func expectCreate(t *testing.T, uc *MockuseCase) *gomock.Call {
	t.Helper()
	end, err := trip.NewCoordinates(59.929, 30.3626)
	if err != nil {
		t.Fatal(err)
	}
	return uc.EXPECT().ExecuteCommand(gomock.Any(), uuid.MustParse(commandID),
		trip.UserID(uuid.MustParse(userID)), trip.DriverID(uuid.MustParse(driverID)), trip.Coordinates{}, end, int64(0))
}

func record(value string, offset int64) *kgo.Record {
	return &kgo.Record{
		Topic: topic, Partition: 2, Offset: offset,
		Key: []byte(driverID), Value: []byte(value),
		Headers: []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}},
	}
}

func TestDLQAllowsNextCommandAndRecordsResults(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	handler, uc, dlq := newHandler(t, provider.Meter("test"))
	ctx := t.Context()
	bad := record("{", 42)
	var sent *kgo.Record
	dlq.EXPECT().Produce(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, r *kgo.Record) error {
		sent = r
		return nil
	})
	if err := handler.Handle(ctx, bad); err != nil {
		t.Fatal(err)
	}
	checkDLQ(t, bad, sent)

	for i, duplicate := range []bool{false, true} {
		expectCreate(t, uc).Return(duplicate, nil)
		if err := handler.Handle(ctx, record(body, 43+int64(i))); err != nil {
			t.Fatal(err)
		}
	}
	unavailable := errors.New("unavailable")
	dlq.EXPECT().Produce(gomock.Any(), gomock.Any()).Return(unavailable)
	if err := handler.Handle(ctx, record("{", 45)); !errors.Is(err, unavailable) {
		t.Fatalf("DLQ publish failure = %v, want %v", err, unavailable)
	}
	assertResults(t, reader, map[string]int64{"success": 1, "duplicate": 1, "dlq": 1, "error": 1})
}

func checkDLQ(t *testing.T, src, sent *kgo.Record) {
	t.Helper()
	if sent == nil || sent.Topic != dlqTopic || !bytes.Equal(sent.Key, src.Key) || !bytes.Equal(sent.Value, src.Value) {
		t.Fatalf("DLQ record = %+v, want original key and value on %s", sent, dlqTopic)
	}
	if len(sent.Headers) != len(src.Headers)+6 || !reflect.DeepEqual(sent.Headers[:len(src.Headers)], src.Headers) {
		t.Fatalf("DLQ headers = %+v, want original headers and six DLQ fields", sent.Headers)
	}
	checkDLQHeaders(t, sent.Headers)
	sent.Key[0], sent.Value[0], sent.Headers[0].Value[0] = 0, 0, 0
	if !reflect.DeepEqual(src, record("{", 42)) {
		t.Fatal("DLQ shares Kafka buffers with the input record")
	}
}

func checkDLQHeaders(t *testing.T, values []kgo.RecordHeader) {
	t.Helper()
	headers := make(map[string]string)
	for _, h := range values {
		headers[h.Key] = string(h.Value)
	}
	if headers["dlq.reason"] != "decode_error" || headers["dlq.error"] == "" || headers["dlq.original_topic"] != topic ||
		headers["dlq.original_partition"] != "2" || headers["dlq.original_offset"] != "42" {
		t.Fatalf("DLQ headers = %v", headers)
	}
	at, err := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"])
	if err != nil || at.IsZero() || at.Location() != time.UTC {
		t.Fatalf("invalid occurrence time: %v", headers)
	}
}

func assertResults(t *testing.T, reader *sdkmetric.ManualReader, want map[string]int64) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	got := make(map[string]int64)
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "tripgo.commands.consumed" {
				continue
			}
			for _, p := range m.Data.(metricdata.Sum[int64]).DataPoints {
				result, _ := p.Attributes.Value("result")
				got[result.AsString()] += p.Value
			}
		}
	}
	if !maps.Equal(got, want) {
		t.Fatalf("consumed results = %v, want %v", got, want)
	}
}

func TestInvalidCommands(t *testing.T) {
	for _, tc := range []struct {
		name, original, replacement string
	}{
		{"trailing JSON", body, body + "{}"},
		{"wrong command ID type", commandID, "invalid"},
		{"missing command ID", "command_id", "_"},
		{"empty user ID", userID, uuid.Nil.String()},
		{"missing driver ID", "driver_id", "_"},
		{"missing price", "price", "_"},
		{"negative price", `"price": 0`, `"price": -1`},
		{"missing start point", "start_point", "_"},
		{"missing latitude", "latitude", "_"},
		{"null longitude", `"longitude": 0`, `"longitude": null`},
		{"start out of range", `"latitude": 0`, `"latitude": 91`},
		{"end out of range", "30.3626", "181"},
		{"missing issued at", "issued_at", "_"},
		{"invalid timestamp", "2026-08-24", "yesterday"},
		{"non-UTC timestamp", "12:00:00Z", "12:00:00+03:00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler, _, dlq := newHandler(t, noop.Meter{})
			dlq.EXPECT().Produce(gomock.Any(), gomock.Any()).Return(nil)
			value := strings.Replace(body, tc.original, tc.replacement, 1)
			if err := handler.Handle(t.Context(), record(value, 1)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestProcessingErrorsGoToDLQ(t *testing.T) {
	for reason, cause := range map[string]error{
		"driver_busy":      trip.ErrDriverBusy,
		"processing_error": errors.New("database unavailable"),
		"validation":       trip.ValidationError{Field: "driver_id", Reason: "invalid"},
	} {
		t.Run(reason, func(t *testing.T) {
			handler, uc, dlq := newHandler(t, noop.Meter{})
			expectCreate(t, uc).Return(false, cause)
			dlq.EXPECT().Produce(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, r *kgo.Record) error {
				for _, header := range r.Headers {
					if header.Key == "dlq.reason" && string(header.Value) == reason {
						return nil
					}
				}
				t.Errorf("missing reason %q, headers %v", reason, r.Headers)
				return nil
			})
			if err := handler.Handle(t.Context(), record(body, 1)); err != nil {
				t.Fatal(err)
			}
		})
	}
}
