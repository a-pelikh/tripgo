package trip

import (
	"log/slog"

	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/a-pelikh/tripgo/internal/generated/trip/v1"
	"github.com/a-pelikh/tripgo/internal/grpc/interceptor"
)

type tripService struct {
	tripv1.UnimplementedTripServiceServer
	create createTripUseCase
	get    getTripUseCase
	finish finishTripUseCase
	add    addPositionUseCase
	list   listPositionsUseCase
	hub    positionHub
}

func New(
	logger *slog.Logger,
	meter metric.Meter,
	createTrip createTripUseCase,
	getTrip getTripUseCase,
	finishTrip finishTripUseCase,
	addPosition addPositionUseCase,
	listPositions listPositionsUseCase,
	hub positionHub,
) (*grpc.Server, error) {
	options, err := interceptor.Options(logger, meter)
	if err != nil {
		return nil, err
	}
	server := grpc.NewServer(options...)
	tripv1.RegisterTripServiceServer(server, &tripService{
		create: createTrip,
		get:    getTrip,
		finish: finishTrip,
		add:    addPosition,
		list:   listPositions,
		hub:    hub,
	})
	check := health.NewServer()
	check.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthv1.HealthCheckResponse_SERVING)
	healthv1.RegisterHealthServer(server, check)
	reflection.Register(server)
	return server, nil
}
