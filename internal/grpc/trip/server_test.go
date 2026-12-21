package trip

import (
	"context"
	"errors"
	"fmt"
	"io"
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
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	tripv1 "github.com/a-pelikh/tripgo/internal/generated/trip/v1"
)

type fixture struct {
	entity domainTrip.Trip
	point  domainTrip.Position
	fault  error
}

func sample(t *testing.T) fixture {
	t.Helper()
	start, err := domainTrip.NewCoordinates(59.9398, 30.3146)
	if err != nil {
		t.Fatal(err)
	}
	end, err := domainTrip.NewCoordinates(0, -45)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2020, time.August, 24, 12, 0, 0, 123, time.UTC)
	entity, err := domainTrip.New(domainTrip.ID(uuid.New()), domainTrip.UserID(uuid.New()), domainTrip.DriverID(uuid.New()), start, end,
		1<<40, domainTrip.StatusActive, at, nil)
	if err != nil {
		t.Fatal(err)
	}
	return fixture{entity: entity, point: domainTrip.Position{ID: 7, TripID: entity.ID(), Coordinates: start, RecordedAt: at.Add(time.Minute)}}
}

type createCase struct{ fixture }

func (c createCase) Execute(_ context.Context, user domainTrip.UserID, driver domainTrip.DriverID, start, end domainTrip.Coordinates, price int64) (domainTrip.Trip, error) {
	if user != c.entity.UserID() || driver != c.entity.DriverID() || start != c.entity.StartPoint() ||
		end != c.entity.EndPoint() || price != c.entity.Price() {
		return domainTrip.Trip{}, errors.New("wrong create arguments")
	}
	return c.entity, c.fault
}

type byIDCase struct {
	fixture
	finish bool
}

func (c byIDCase) Execute(_ context.Context, id domainTrip.ID) (domainTrip.Trip, error) {
	if id != c.entity.ID() {
		return domainTrip.Trip{}, errors.New("wrong trip ID")
	}
	if c.finish {
		if err := c.entity.Finish(c.point.RecordedAt); err != nil {
			return domainTrip.Trip{}, err
		}
	}
	return c.entity, c.fault
}

type addCase struct{ fixture }

func (c addCase) Execute(_ context.Context, id domainTrip.ID, coord domainTrip.Coordinates, at time.Time) (domainTrip.Position, error) {
	if id != c.entity.ID() || coord != c.point.Coordinates || !at.Equal(c.point.RecordedAt) {
		return domainTrip.Position{}, errors.New("wrong add arguments")
	}
	return c.point, c.fault
}

type listCase struct{ fixture }

func (c listCase) ExecuteFiltered(_ context.Context, id domainTrip.ID, filter domainTrip.PositionFilter) ([]domainTrip.Position, error) {
	if id != c.entity.ID() || filter.From == nil || !filter.From.Equal(c.entity.StartedAt()) ||
		filter.To == nil || !filter.To.Equal(c.point.RecordedAt) || filter.Limit != 3 {
		return nil, errors.New("wrong list arguments")
	}
	return []domainTrip.Position{c.point}, c.fault
}

func connect(t *testing.T, f fixture, hub positionHub) *grpc.ClientConn {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server, err := New(logger, otel.Meter("test"), createCase{f}, byIDCase{fixture: f},
		byIDCase{fixture: f, finish: true}, addCase{f}, listCase{f}, hub)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := server.GetServiceInfo()["grpc.reflection.v1.ServerReflection"]; !ok {
		t.Fatal("reflection not registered")
	}
	listener := bufconn.Listen(1 << 20)
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve gRPC: %v", err)
		}
	}()
	t.Cleanup(server.GracefulStop)
	conn, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

type rpc struct {
	method string
	req    proto.Message
	want   proto.Message
}

func (f fixture) calls() []rpc {
	id := uuid.UUID(f.entity.ID()).String()
	user := uuid.UUID(f.entity.UserID()).String()
	driver := uuid.UUID(f.entity.DriverID()).String()
	start := &tripv1.Coordinates{Latitude: 59.9398, Longitude: 30.3146}
	end := &tripv1.Coordinates{Longitude: -45}
	began := timestamppb.New(f.entity.StartedAt())
	at := timestamppb.New(f.point.RecordedAt)
	active := &tripv1.Trip{
		Id: id, UserId: user, DriverId: driver, Price: 1 << 40, StartPoint: start, EndPoint: end,
		Status: tripv1.TripStatus_TRIP_STATUS_ACTIVE, StartedAt: began,
	}
	completed := proto.CloneOf(active)
	completed.Status = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	completed.FinishedAt = at
	point := &tripv1.Position{Id: 7, TripId: id, Coordinates: start, RecordedAt: at}
	return []rpc{
		{tripv1.TripService_CreateTrip_FullMethodName, &tripv1.CreateTripRequest{UserId: user, DriverId: driver, StartPoint: start, EndPoint: end, Price: 1 << 40}, active},
		{tripv1.TripService_GetTrip_FullMethodName, &tripv1.GetTripRequest{TripId: id}, active},
		{tripv1.TripService_FinishTrip_FullMethodName, &tripv1.FinishTripRequest{TripId: id}, completed},
		{tripv1.TripService_AddPosition_FullMethodName, &tripv1.AddPositionRequest{TripId: id, Coordinates: start, RecordedAt: at}, point},
		{tripv1.TripService_ListPositions_FullMethodName, &tripv1.ListPositionsRequest{TripId: id, From: began, To: at, Limit: 3}, &tripv1.ListPositionsResponse{Positions: []*tripv1.Position{point}}},
	}
}

func TestTripService(t *testing.T) {
	secret := errors.New("sensitive database detail")
	for _, tc := range []struct {
		cause error
		code  codes.Code
	}{
		{nil, codes.OK},
		{domainTrip.ValidationError{Field: "price", Reason: "negative"}, codes.InvalidArgument},
		{domainTrip.ErrTripNotFound, codes.NotFound},
		{domainTrip.ErrTripCompleted, codes.FailedPrecondition},
		{domainTrip.ErrDriverBusy, codes.AlreadyExists},
		{secret, codes.Internal},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			f := sample(t)
			if tc.cause != nil {
				f.fault = fmt.Errorf("use case: %w", tc.cause)
			}
			conn := connect(t, f, nil)
			for _, call := range f.calls() {
				t.Run(call.method, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
					defer cancel()
					got := call.want.ProtoReflect().New().Interface()
					err := conn.Invoke(ctx, call.method, call.req, got)
					if status.Code(err) != tc.code {
						t.Fatalf("got %v, want %s", err, tc.code)
					}
					if err == nil && !proto.Equal(got, call.want) {
						t.Errorf("got %v, want %v", got, call.want)
					}
					if err != nil && strings.Contains(err.Error(), secret.Error()) {
						t.Error("internal error leaked")
					}
					empty := call.req.ProtoReflect().New().Interface()
					if err := conn.Invoke(ctx, call.method, empty, got); status.Code(err) != codes.InvalidArgument {
						t.Errorf("empty request: got %v, want InvalidArgument", err)
					}
				})
			}
		})
	}
}

func TestServerDuration(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() {
		otel.SetMeterProvider(previous)
		_ = provider.Shutdown(context.Background())
	})

	f := sample(t)
	client := tripv1.NewTripServiceClient(connect(t, f, nil))
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: uuid.UUID(f.entity.ID()).String()}); err != nil {
		t.Fatal(err)
	}
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("stream error = %v, want InvalidArgument", err)
	}

	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	var duration metricdata.Metrics
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "rpc.server.call.duration":
				t.Error("unexpected rpc.server.call.duration")
			case "rpc.server.duration":
				duration = m
			}
		}
	}
	histogram, ok := duration.Data.(metricdata.Histogram[float64])
	if !ok || duration.Unit != "ms" {
		t.Fatalf("want RPC server duration histogram in milliseconds, got %v", duration)
	}
	want := map[string]codes.Code{"GetTrip": codes.OK, "WatchTripPositions": codes.InvalidArgument}
	for _, point := range histogram.DataPoints {
		method, _ := point.Attributes.Value("rpc.method")
		code, _ := point.Attributes.Value("rpc.grpc.status_code")
		expected, ok := want[method.AsString()]
		if !ok || code != attribute.IntValue(int(expected)) || point.Count != 1 || point.Sum <= 0 {
			t.Errorf("unexpected server duration: %v", point)
		}
		delete(want, method.AsString())
	}
	if len(want) != 0 {
		t.Errorf("missing rpc.server.duration for %v", want)
	}
}

func TestHealthAndTraceContext(t *testing.T) {
	oldProvider, oldPropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTextMapPropagator(oldPropagator)
		otel.SetTracerProvider(oldProvider)
		_ = provider.Shutdown(context.Background())
	})

	conn := connect(t, sample(t), nil)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	const traceID = "00f067aa0ba902b700f067aa0ba902b7"
	ctx = metadata.AppendToOutgoingContext(ctx, "traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
	resp, err := healthv1.NewHealthClient(conn).Check(ctx, &healthv1.HealthCheckRequest{Service: tripv1.TripService_ServiceDesc.ServiceName})
	if err != nil || resp.GetStatus() != healthv1.HealthCheckResponse_SERVING {
		t.Fatalf("health: got %v, %v", resp, err)
	}
	spans := recorder.Started()
	if len(spans) != 1 || !spans[0].Parent().IsRemote() || spans[0].SpanContext().TraceID().String() != traceID {
		t.Errorf("server failed to continue the remote trace: %v", spans)
	}
}

func TestAddPositionInvalidTime(t *testing.T) {
	f := sample(t)
	client := tripv1.NewTripServiceClient(connect(t, f, nil))
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	for _, at := range []*timestamppb.Timestamp{nil, {Nanos: -1}, timestamppb.New(time.Time{}), timestamppb.New(time.Now().Add(time.Hour))} {
		req := &tripv1.AddPositionRequest{TripId: uuid.UUID(f.entity.ID()).String(), Coordinates: &tripv1.Coordinates{}, RecordedAt: at}
		if _, err := client.AddPosition(ctx, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("timestamp %v: got %v, want InvalidArgument", at, err)
		}
	}
}
