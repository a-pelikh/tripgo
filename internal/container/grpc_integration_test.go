//go:build integration

package container

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/a-pelikh/tripgo/api"
	"github.com/a-pelikh/tripgo/internal/config"
	tripv1 "github.com/a-pelikh/tripgo/internal/generated/trip/v1"
)

func TestTripTransportsWithoutBroker(t *testing.T) {
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	// FinishTrip должен записать событие даже без доступа к брокеру.
	cfg.Kafka.Brokers = []string{"127.0.0.1:1"}
	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1024 * 1024)
	served := make(chan error, 1)
	go func() { served <- app.GRPCServer.Serve(listener) }()
	t.Cleanup(func() {
		app.Hub.Close()
		app.GRPCServer.GracefulStop()
		if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve gRPC: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := app.Close(ctx); err != nil {
			t.Errorf("close app: %v", err)
		}
	})

	conn, err := grpc.NewClient("passthrough:///trip",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close gRPC connection: %v", err)
		}
	})
	client := tripv1.NewTripServiceClient(conn)
	t.Run("HTTP position reaches stream and gRPC finish closes it", func(t *testing.T) {
		checkPositionStream(t, app, client)
	})
	t.Run("HTTP finish still returns 200", func(t *testing.T) {
		checkHTTPFinish(t, app, client)
	})
}

func checkPositionStream(t *testing.T, app *Container, client tripv1.TripServiceClient) {
	t.Helper()
	router := app.Server.Handler
	var created api.Trip
	requestJSON(t, router, http.MethodPost, "/api/v1/trips", api.CreateTripJSONRequestBody{
		UserId: uuid.New(), DriverId: uuid.New(), Price: 1450,
		StartPoint: api.Coordinates{Latitude: 59.93, Longitude: 30.33},
		EndPoint:   api.Coordinates{Latitude: 60, Longitude: 31},
	}, http.StatusCreated, &created)
	id := created.Id.String()
	cleanupTransportTrip(t, app, id)
	path := "/api/v1/trips/" + id

	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id})
	if err != nil {
		t.Fatal(err)
	}
	// Сервер отправляет заголовки после регистрации подписчика.
	if _, err := stream.Header(); err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Truncate(time.Microsecond)
	var saved api.TripPosition
	requestJSON(t, router, http.MethodPost, path+"/positions", api.PositionData{
		Coordinates: created.EndPoint, RecordedAt: at,
	}, http.StatusCreated, &saved)
	point, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if point.Id != saved.Id || point.TripId != id || !point.RecordedAt.AsTime().Equal(at) ||
		point.Coordinates.GetLatitude() != saved.Coordinates.Latitude || point.Coordinates.GetLongitude() != saved.Coordinates.Longitude {
		t.Fatalf("stream position = %v, HTTP position = %+v", point, saved)
	}

	var active api.Trip
	requestJSON(t, router, http.MethodGet, path, nil, http.StatusOK, &active)
	if active.Status != api.Active || active.FinishedAt != nil || active.LastPositionAt == nil || !active.LastPositionAt.Equal(at) {
		t.Fatalf("HTTP trip after position = %+v", active)
	}
	got, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id})
	if err != nil {
		t.Fatal(err)
	}
	want := &tripv1.Trip{
		Id:             active.Id.String(),
		UserId:         active.UserId.String(),
		DriverId:       active.DriverId.String(),
		StartPoint:     &tripv1.Coordinates{Latitude: active.StartPoint.Latitude, Longitude: active.StartPoint.Longitude},
		EndPoint:       &tripv1.Coordinates{Latitude: active.EndPoint.Latitude, Longitude: active.EndPoint.Longitude},
		Status:         tripv1.TripStatus_TRIP_STATUS_ACTIVE,
		Price:          active.Price,
		StartedAt:      timestamppb.New(active.StartedAt),
		LastPositionAt: timestamppb.New(*active.LastPositionAt),
	}
	if !proto.Equal(got, want) {
		t.Fatalf("gRPC trip = %v, HTTP trip = %+v", got, active)
	}

	finished, err := client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id})
	if err != nil {
		t.Fatal(err)
	}
	if finished.Status != tripv1.TripStatus_TRIP_STATUS_COMPLETED || finished.FinishedAt == nil || !finished.LastPositionAt.AsTime().Equal(at) {
		t.Fatalf("gRPC finish = %v", finished)
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected stream EOF after finish, got %v", err)
	}
	var problem api.Problem
	requestJSON(t, router, http.MethodPost, path+"/finish", nil, http.StatusConflict, &problem)
	if problem.Code != "trip_completed" {
		t.Fatalf("repeated HTTP finish = %+v", problem)
	}
}

func checkHTTPFinish(t *testing.T, app *Container, client tripv1.TripServiceClient) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	created, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{
		UserId: uuid.NewString(), DriverId: uuid.NewString(), Price: 900,
		StartPoint: &tripv1.Coordinates{Latitude: 59, Longitude: 30},
		EndPoint:   &tripv1.Coordinates{Latitude: 60, Longitude: 31},
	})
	if err != nil {
		t.Fatal(err)
	}
	cleanupTransportTrip(t, app, created.Id)
	var finished api.Trip
	requestJSON(t, app.Server.Handler, http.MethodPost, "/api/v1/trips/"+created.Id+"/finish", nil, http.StatusOK, &finished)
	if finished.Id.String() != created.Id || finished.Status != api.Completed || finished.FinishedAt == nil {
		t.Fatalf("HTTP finish = %+v", finished)
	}
	persisted, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: created.Id})
	if err != nil || persisted.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED {
		t.Fatalf("trip after HTTP finish = %v, error = %v", persisted, err)
	}
}

func cleanupTransportTrip(t *testing.T, app *Container, id string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, err := app.pool.Exec(ctx, "DELETE FROM outbox_events WHERE aggregate_id = $1", id); err != nil {
			t.Errorf("clean up test event: %v", err)
		}
		if _, err := app.pool.Exec(ctx, "DELETE FROM trips WHERE id = $1", id); err != nil {
			t.Errorf("clean up trip %s: %v", id, err)
		}
	})
}
