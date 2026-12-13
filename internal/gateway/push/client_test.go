package push_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/gateway/push"
)

func TestRequestPosition(t *testing.T) {
	tripID, driverID := uuid.New(), uuid.New()
	for _, status := range []int{http.StatusAccepted, http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/api/v1/push" || r.Header.Get("Content-Type") != "application/json" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
				}
				var msg struct {
					RequestID string            `json:"request_id"`
					Recipient string            `json:"recipient_id"`
					Kind      string            `json:"kind"`
					Data      map[string]string `json:"data"`
				}
				if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
					t.Error(err)
				}
				if msg.Kind != "REQUEST_POSITION" || msg.Recipient != driverID.String() || msg.Data["trip_id"] != tripID.String() || msg.RequestID == "" {
					t.Errorf("unexpected push: %+v", msg)
				}
				w.WriteHeader(status)
			}))
			defer server.Close()
			c, err := push.New(server.URL, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			err = c.RequestPosition(context.Background(), domainTrip.ID(tripID), domainTrip.DriverID(driverID))
			if (err == nil) != (status == http.StatusAccepted) {
				t.Fatalf("status %d, error %v", status, err)
			}
		})
	}
}
