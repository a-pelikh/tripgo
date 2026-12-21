//go:build integration

package container

import (
	"context"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/a-pelikh/tripgo/internal/config"
	"github.com/a-pelikh/tripgo/internal/domain/trip"
	"github.com/a-pelikh/tripgo/internal/gateway/push"
)

func TestPushServiceGRPC(t *testing.T) {
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	client, err := push.New(cfg.Push, cfg.Retry, slog.Default(), noop.Meter{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), cfg.Push.RequestTimeout)
	defer cancel()
	if err := client.RequestPosition(ctx, trip.ID(uuid.New()), trip.DriverID(uuid.New())); err != nil {
		t.Fatal(err)
	}
}
