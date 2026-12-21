//go:build integration

package container

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/a-pelikh/tripgo/api"
	"github.com/a-pelikh/tripgo/internal/config"
	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/infra/postgres/transaction"
	positionRepository "github.com/a-pelikh/tripgo/internal/repository/position"
)

func TestTripPositionsHTTP(t *testing.T) {
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	app, err := New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Close(ctx); err != nil {
			t.Errorf("close app: %v", err)
		}
	})

	router := app.Server.Handler
	start := api.Coordinates{Latitude: 59.93, Longitude: 30.33}
	end := api.Coordinates{Latitude: 60, Longitude: 31}
	var trip api.Trip
	requestJSON(t, router, http.MethodPost, "/api/v1/trips", api.CreateTripJSONRequestBody{
		UserId: uuid.New(), DriverId: uuid.New(), StartPoint: start, EndPoint: end, Price: 100,
	}, http.StatusCreated, &trip)
	t.Cleanup(func() {
		if _, err := app.pool.Exec(ctx, "DELETE FROM outbox_events WHERE aggregate_id = $1", trip.Id); err != nil {
			t.Errorf("clean up test event: %v", err)
		}
		if _, err := app.pool.Exec(ctx, "DELETE FROM trips WHERE id = $1", trip.Id); err != nil {
			t.Errorf("clean up test trip: %v", err)
		}
	})
	tripPath := "/api/v1/trips/" + trip.Id.String()
	path := tripPath + "/positions"
	var route api.TripPositionsResponse
	requestJSON(t, router, http.MethodGet, path, nil, http.StatusOK, &route)
	if route.Positions == nil || len(route.Positions) != 0 {
		t.Fatalf("empty route = %#v", route.Positions)
	}

	newest := time.Now().UTC().Truncate(time.Microsecond)
	older := newest.Add(-time.Minute)
	points := []api.PositionData{
		{Coordinates: end, RecordedAt: newest},
		{Coordinates: start, RecordedAt: older},
		{Coordinates: end, RecordedAt: older},
	}
	ids := make([]int64, len(points))
	for i, point := range points {
		var saved api.TripPosition
		requestJSON(t, router, http.MethodPost, path, point, http.StatusCreated, &saved)
		if saved.Id <= 0 || saved.TripId != trip.Id || !saved.RecordedAt.Equal(point.RecordedAt) || saved.Coordinates != point.Coordinates {
			t.Fatalf("POST position = %+v, request = %+v", saved, point)
		}
		ids[i] = saved.Id
	}

	t.Run("rollback restores both tables", func(t *testing.T) {
		tx := transaction.New(app.Logger, app.pool, cfg.DB.QueryTimeout)
		repo := positionRepository.New(app.pool, cfg.DB.QueryTimeout)
		rollback := errors.New("rollback test transaction")
		err := tx.Do(ctx, func(ctx context.Context) error {
			if _, err := repo.Save(ctx, domainTrip.Position{TripID: domainTrip.ID(trip.Id), RecordedAt: newest.Add(time.Second)}); err != nil {
				return err
			}
			return rollback
		})
		if !errors.Is(err, rollback) {
			t.Fatalf("rollback error = %v", err)
		}
		var last time.Time
		var count int
		if err := app.pool.QueryRow(ctx, "SELECT last_position_at FROM trips WHERE id = $1", trip.Id).Scan(&last); err != nil {
			t.Fatal(err)
		}
		if err := app.pool.QueryRow(ctx, "SELECT COUNT(*) FROM trip_positions WHERE trip_id = $1", trip.Id).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if !last.Equal(newest) || count != len(points) {
			t.Fatalf("after rollback: last = %v, count = %d", last, count)
		}
	})

	requestJSON(t, router, http.MethodPost, tripPath+"/finish", nil, http.StatusOK, nil)
	var problem api.Problem
	requestJSON(t, router, http.MethodPost, path, points[0], http.StatusConflict, &problem)
	if problem.Code != "trip_completed" {
		t.Fatal(problem.Code)
	}
	requestJSON(t, router, http.MethodGet, path, nil, http.StatusOK, &route)
	if len(route.Positions) != 3 || route.Positions[0].Id != ids[1] || route.Positions[1].Id != ids[2] || route.Positions[2].Id != ids[0] {
		t.Fatalf("route after finish = %+v", route.Positions)
	}
	missing := "/api/v1/trips/" + uuid.NewString() + "/positions"
	for _, method := range []string{http.MethodGet, http.MethodPost} {
		var body any
		if method == http.MethodPost {
			body = points[0]
		}
		requestJSON(t, router, method, missing, body, http.StatusNotFound, &problem)
		if problem.Code != "trip_not_found" {
			t.Fatal(problem.Code)
		}
	}
}

func requestJSON(t *testing.T, router http.Handler, method, path string, body any, status int, result any) {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, req)
	if resp.Code != status {
		t.Fatalf("%s %s = %d, want %d: %s", method, path, resp.Code, status, resp.Body)
	}
	if result != nil {
		if err := json.Unmarshal(resp.Body.Bytes(), result); err != nil {
			t.Fatal(err)
		}
	}
}
