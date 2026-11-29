package create_test

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/a-pelikh/tripgo/api"
	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/http/middleware"
	"github.com/a-pelikh/tripgo/internal/http/position/create"
)

const validBody = `{"coordinates":{"latitude":0,"longitude":30.33},"recorded_at":"2020-01-02T03:04:05Z"}`

func TestCreateTripPosition(t *testing.T) {
	tripID := uuid.New()
	at := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	point, err := domainTrip.NewCoordinates(0, 30.33)
	if err != nil {
		t.Fatal(err)
	}
	saved := domainTrip.Position{ID: 42, TripID: domainTrip.ID(tripID), Coordinates: point, RecordedAt: at}

	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"saved", nil, http.StatusCreated, ""},
		{"unknown trip", domainTrip.ErrTripNotFound, http.StatusNotFound, "trip_not_found"},
		{"completed trip", domainTrip.ErrTripCompleted, http.StatusConflict, "trip_completed"},
		{"storage error", errors.New("storage offline"), http.StatusInternalServerError, "internal_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			uc := NewMockuseCase(gomock.NewController(t))
			uc.EXPECT().Execute(gomock.Any(), saved.TripID, point, at).Return(saved, tc.err)
			resp := serve(t, tripID, validBody, uc)
			if resp.Code != tc.status {
				t.Fatalf("status = %d, body = %s", resp.Code, resp.Body)
			}
			if tc.err != nil {
				var problem api.Problem
				if err := json.Unmarshal(resp.Body.Bytes(), &problem); err != nil || problem.Code != tc.code {
					t.Fatalf("unexpected problem: %s", resp.Body)
				}
				return
			}
			var got api.TripPosition
			if err := json.Unmarshal(resp.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if got.Id != 42 || got.TripId != tripID || !got.RecordedAt.Equal(at) ||
				got.Coordinates != (api.Coordinates{Latitude: 0, Longitude: 30.33}) {
				t.Fatalf("unexpected response: %+v", got)
			}
		})
	}
}

func TestCreateTripPositionInvalidRequest(t *testing.T) {
	for _, body := range []string{
		`{`,
		`{"coordinates":{"latitude":91,"longitude":30},"recorded_at":"2020-01-02T03:04:05Z"}`,
		`{"coordinates":{"longitude":30},"recorded_at":"2020-01-02T03:04:05Z"}`,
		`{"coordinates":{"latitude":0,"longitude":0}}`,
		`{"coordinates":{"latitude":0,"longitude":0},"recorded_at":"tomorrow"}`,
		strings.Replace(validBody, "2020-01-02T03:04:05Z", time.Now().Add(2*time.Minute).Format(time.RFC3339), 1),
	} {
		uc := NewMockuseCase(gomock.NewController(t))
		resp := serve(t, uuid.New(), body, uc)
		if resp.Code != http.StatusBadRequest {
			t.Fatalf("body = %s, status = %d", body, resp.Code)
		}
	}
}

func serve(t *testing.T, tripID uuid.UUID, body string, uc *MockuseCase) *httptest.ResponseRecorder {
	t.Helper()
	spec, err := api.GetSpec()
	if err != nil {
		t.Fatal(err)
	}
	handler := create.New(slog.New(slog.NewJSONHandler(io.Discard, nil)), uc)
	validated := middleware.Validate(spec, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.CreateTripPosition(w, r, tripID)
	}))
	req := httptest.NewRequest(http.MethodPost, "/api/v1/trips/"+tripID.String()+"/positions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp := httptest.NewRecorder()
	validated.ServeHTTP(resp, req)
	return resp
}
