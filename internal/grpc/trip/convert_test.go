package trip

import (
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	tripv1 "github.com/a-pelikh/tripgo/internal/generated/trip/v1"
)

func TestCoordinatesAndID(t *testing.T) {
	t.Parallel()
	for _, bad := range []*tripv1.Coordinates{nil, {Latitude: math.NaN()}, {Longitude: 181}} {
		if _, err := parseCoordinates(bad, "point"); err == nil {
			t.Errorf("accepted %v", bad)
		}
	}
	for _, bad := range []string{"", "not a uuid", uuid.Nil.String()} {
		if _, err := parseTripID(bad); err == nil {
			t.Errorf("accepted trip ID %q", bad)
		}
	}

	original := domainTrip.Position{ID: 12, TripID: domainTrip.ID(uuid.New()), RecordedAt: time.Unix(0, 0)}
	wire := toProtoPosition(original)
	coords, err := parseCoordinates(wire.Coordinates, "point")
	if err != nil || coords != original.Coordinates {
		t.Errorf("zero coordinates: %v, %v", coords, err)
	}
	id, err := parseTripID(wire.TripId)
	if err != nil || id != original.TripID {
		t.Errorf("ID: %v, %v", id, err)
	}
	at, err := parseTime(wire.RecordedAt, "recorded_at")
	if err != nil || !at.Equal(original.RecordedAt) {
		t.Errorf("Unix epoch: %v, %v", at, err)
	}
}

func TestTimestamps(t *testing.T) {
	t.Parallel()
	for _, bad := range []*timestamppb.Timestamp{nil, {Nanos: -1}, {Seconds: 253402300800}} {
		if _, err := parseTime(bad, "recorded_at"); err == nil {
			t.Errorf("accepted invalid timestamp %v", bad)
		}
	}
	if at, err := parseOptionalTime(nil, "from"); at != nil || err != nil {
		t.Errorf("missing timestamp: %v, %v", at, err)
	}
	if _, err := parseOptionalTime(&timestamppb.Timestamp{Nanos: -1}, "to"); err == nil {
		t.Error("accepted invalid filter timestamp")
	}
	if point := toProtoPosition(domainTrip.Position{}); point.RecordedAt != nil {
		t.Error("encoded zero time")
	}
	entity := toProtoTrip(domainTrip.Trip{})
	if entity.StartedAt != nil || entity.FinishedAt != nil || entity.LastPositionAt != nil ||
		entity.Status != tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED {
		t.Errorf("empty trip: %v", entity)
	}
}

func TestLastPositionTime(t *testing.T) {
	t.Parallel()
	f := sample(t)
	at := f.point.RecordedAt
	entity := f.entity.WithLastPositionAt(&at)
	at = time.Time{}
	got := toProtoTrip(entity)
	if got.LastPositionAt == nil || !got.LastPositionAt.AsTime().Equal(f.point.RecordedAt) {
		t.Errorf("last_position_at = %v, want %v", got.LastPositionAt, f.point.RecordedAt)
	}
}
