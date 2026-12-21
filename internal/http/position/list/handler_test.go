package list_test

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/a-pelikh/tripgo/api"
	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/http/position/list"
)

func TestListTripPositions(t *testing.T) {
	tripID := uuid.New()
	at := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	coords, err := domainTrip.NewCoordinates(59.93, 30.33)
	if err != nil {
		t.Fatal(err)
	}
	point := domainTrip.Position{ID: 8, TripID: domainTrip.ID(tripID), Coordinates: coords, RecordedAt: at}
	later := point
	later.ID = 3
	later.RecordedAt = at.Add(time.Minute)
	apiCoords := api.Coordinates{Latitude: 59.93, Longitude: 30.33}

	for _, tc := range []struct {
		name string
		rows []domainTrip.Position
		want []api.TripPosition
	}{
		{"empty route", nil, []api.TripPosition{}},
		{"route", []domainTrip.Position{point, later}, []api.TripPosition{
			{Id: 8, TripId: tripID, Coordinates: apiCoords, RecordedAt: at},
			{Id: 3, TripId: tripID, Coordinates: apiCoords, RecordedAt: later.RecordedAt},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			uc := NewMockuseCase(gomock.NewController(t))
			uc.EXPECT().Execute(gomock.Any(), domainTrip.ID(tripID)).Return(tc.rows, nil)
			resp := serve(uc, tripID)
			var got api.TripPositionsResponse
			if resp.Code != http.StatusOK || resp.Header().Get("Content-Type") != "application/json" {
				t.Fatalf("response = %d %s", resp.Code, resp.Body)
			}
			if err := json.Unmarshal(resp.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got.Positions, tc.want) {
				t.Fatalf("positions = %#v, want %#v", got.Positions, tc.want)
			}
		})
	}
}

func TestListTripPositionsErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		tripID uuid.UUID
		err    error
		status int
		code   string
	}{
		{"empty id", uuid.Nil, nil, http.StatusBadRequest, "invalid_request"},
		{"missing trip", uuid.New(), domainTrip.ErrTripNotFound, http.StatusNotFound, "trip_not_found"},
		{"storage failure", uuid.New(), errors.New("private storage details"), http.StatusInternalServerError, "internal_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			uc := NewMockuseCase(gomock.NewController(t))
			if tc.err != nil {
				uc.EXPECT().Execute(gomock.Any(), domainTrip.ID(tc.tripID)).Return(nil, tc.err)
			}
			resp := serve(uc, tc.tripID)
			var problem api.Problem
			if err := json.Unmarshal(resp.Body.Bytes(), &problem); err != nil {
				t.Fatal(err)
			}
			if resp.Code != tc.status || problem.Code != tc.code || strings.Contains(resp.Body.String(), "private storage details") {
				t.Fatalf("response = %d %s", resp.Code, resp.Body)
			}
		})
	}
}

func serve(uc *MockuseCase, tripID uuid.UUID) *httptest.ResponseRecorder {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	request := httptest.NewRequest(http.MethodGet, "/api/v1/trips/"+tripID.String()+"/positions", nil)
	resp := httptest.NewRecorder()
	list.New(logger, uc).ListTripPositions(resp, request, tripID)
	return resp
}
