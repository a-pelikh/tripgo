package create

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/a-pelikh/tripgo/api"
	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/http/domainerror"
)

type Handler struct {
	logger  *slog.Logger
	useCase useCase
}

func New(logger *slog.Logger, useCase useCase) *Handler {
	return &Handler{logger: logger.With("component", "create_position_handler"), useCase: useCase}
}

func (h *Handler) CreateTripPosition(w http.ResponseWriter, r *http.Request, tripID api.TripId) {
	if tripID == uuid.Nil {
		domainerror.InvalidRequest(w, r, "Trip ID is invalid")
		return
	}

	var request api.CreateTripPositionJSONRequestBody
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		domainerror.InvalidRequest(w, r, "Request body is invalid")
		return
	}
	if request.RecordedAt.IsZero() || request.RecordedAt.After(time.Now().Add(time.Minute)) {
		domainerror.InvalidRequest(w, r, "Recorded time is invalid")
		return
	}
	coordinates, err := domainTrip.NewCoordinates(request.Coordinates.Latitude, request.Coordinates.Longitude)
	if err != nil {
		domainerror.Write(w, r, err)
		return
	}

	position, err := h.useCase.Execute(r.Context(), domainTrip.ID(tripID), coordinates, request.RecordedAt)
	if err != nil {
		if domainerror.Write(w, r, err) >= http.StatusInternalServerError {
			h.logger.ErrorContext(r.Context(), "failed to create trip position", "error", err)
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(toAPI(position))
}
