package push

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	pushv1 "github.com/a-pelikh/tripgo/internal/generated/push/v1"
)

type pushServer struct {
	pushv1.UnimplementedPushServiceServer
	send func(context.Context, *pushv1.SendPushRequest) error
}

func (s *pushServer) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return &pushv1.SendPushResponse{}, s.send(ctx, req)
}

func testClient(t *testing.T, timeout time.Duration, server *pushServer) (*Client, *bytes.Buffer, *sdkmetric.ManualReader) {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer()
	pushv1.RegisterPushServiceServer(srv, server)
	go func() {
		if err := srv.Serve(listener); err != nil {
			t.Errorf("serve push: %v", err)
		}
	}()
	t.Cleanup(srv.Stop)

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() {
		otel.SetMeterProvider(previous)
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	client, err := newClient("passthrough:///push", timeout, logger, provider.Meter("test"),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client, &logs, reader
}

func TestRequestPosition(t *testing.T) {
	previous := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTextMapPropagator(previous) })
	span := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}})
	ctx := trace.ContextWithSpanContext(t.Context(), span)
	tripID, driverID := uuid.New(), uuid.New()
	ids := make(chan string, 2)
	server := &pushServer{send: func(ctx context.Context, req *pushv1.SendPushRequest) error {
		if req.Kind != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION || req.RecipientId != driverID.String() || req.Data["trip_id"] != tripID.String() {
			t.Errorf("unexpected push: %v", req)
		}
		if err := uuid.Validate(req.RequestId); err != nil {
			t.Errorf("invalid request ID: %v", err)
		}
		if got := metadata.ValueFromIncomingContext(ctx, "traceparent"); len(got) != 1 || !strings.Contains(got[0], span.TraceID().String()) {
			t.Errorf("traceparent = %v, want trace %v", got, span.TraceID())
		}
		ids <- req.RequestId
		return nil
	}}
	client, _, reader := testClient(t, time.Second, server)
	for range 2 {
		if err := client.RequestPosition(ctx, domainTrip.ID(tripID), domainTrip.DriverID(driverID)); err != nil {
			t.Fatal(err)
		}
	}
	if len(ids) != 2 {
		t.Fatalf("received %d requests, want 2", len(ids))
	}
	first, second := <-ids, <-ids
	if first == second {
		t.Error("reused request ID")
	}
	assertPushMetrics(t, reader, codes.OK, 2)
}

func TestRequestPositionErrors(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded} {
		t.Run(code.String(), func(t *testing.T) {
			timeout := time.Second
			if code == codes.DeadlineExceeded {
				timeout = 100 * time.Millisecond
			}
			server := &pushServer{send: func(ctx context.Context, _ *pushv1.SendPushRequest) error {
				if code == codes.DeadlineExceeded {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(time.Second):
						return nil
					}
				}
				return status.Error(code, "push failed")
			}}
			client, logs, reader := testClient(t, timeout, server)
			err := client.RequestPosition(t.Context(), domainTrip.ID(uuid.New()), domainTrip.DriverID(uuid.New()))
			if status.Code(err) != code {
				t.Fatalf("error = %v, want %v", err, code)
			}
			if !strings.Contains(logs.String(), "grpc_code="+code.String()) {
				t.Errorf("missing %v in logs: %s", code, logs.String())
			}
			assertPushMetrics(t, reader, code, 1)
		})
	}
}

func assertPushMetrics(t *testing.T, reader *sdkmetric.ManualReader, code codes.Code, want uint32) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	metrics := make(map[string]metricdata.Metrics)
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			metrics[m.Name] = m
		}
	}
	if _, ok := metrics["rpc.client.call.duration"]; ok {
		t.Error("unexpected rpc.client.call.duration")
	}
	requests, ok := metrics["tripgo.push.requests"].Data.(metricdata.Sum[int64])
	if !ok || len(requests.DataPoints) != 1 {
		t.Fatalf("want one push request counter, got %v", requests)
	}
	count := requests.DataPoints[0]
	if value, _ := count.Attributes.Value("grpc_code"); value.AsString() != code.String() || count.Value != int64(want) {
		t.Errorf("want %d requests with grpc_code=%s, got %v", want, code, count)
	}

	duration := metrics["rpc.client.duration"]
	histogram, ok := duration.Data.(metricdata.Histogram[float64])
	if !ok || duration.Unit != "ms" || len(histogram.DataPoints) != 1 {
		t.Fatalf("want RPC client duration histogram in milliseconds, got %v", duration)
	}
	labels := attribute.NewSet(attribute.String("rpc.method", "SendPush"), attribute.Int("rpc.grpc.status_code", int(code)))
	point := histogram.DataPoints[0]
	if point.Count != uint64(want) || point.Sum <= 0 || !point.Attributes.Equals(&labels) {
		t.Errorf("want %d durations with %v, got %v", want, labels, point)
	}
}
