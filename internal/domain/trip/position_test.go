package trip_test

import (
	"errors"
	"testing"
	"time"

	"github.com/a-pelikh/tripgo/internal/domain/trip"
)

func TestPositionFilter(t *testing.T) {
	t.Parallel()
	start := time.Unix(10, 0)
	end := start.Add(time.Minute)

	for _, filter := range []trip.PositionFilter{{}, {From: &start}, {To: &end}, {From: &start, To: &start, Limit: 1}} {
		if err := filter.Validate(); err != nil {
			t.Errorf("filter %+v: %v", filter, err)
		}
	}
	for _, filter := range []trip.PositionFilter{{From: &end, To: &start}, {Limit: -1}} {
		var invalid trip.ValidationError
		if !errors.As(filter.Validate(), &invalid) {
			t.Errorf("expected validation error for %+v", filter)
		}
	}
}
