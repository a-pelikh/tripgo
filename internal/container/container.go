package container

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"github.com/a-pelikh/tripgo/api"
	"github.com/a-pelikh/tripgo/internal/config"
	"github.com/a-pelikh/tripgo/internal/consumer/tripcommands"
	"github.com/a-pelikh/tripgo/internal/gateway/push"
	tripGRPC "github.com/a-pelikh/tripgo/internal/grpc/trip"
	httpTransport "github.com/a-pelikh/tripgo/internal/http"
	"github.com/a-pelikh/tripgo/internal/http/health"
	"github.com/a-pelikh/tripgo/internal/http/middleware"
	createPositionHandler "github.com/a-pelikh/tripgo/internal/http/position/create"
	listPositionsHandler "github.com/a-pelikh/tripgo/internal/http/position/list"
	"github.com/a-pelikh/tripgo/internal/http/ready"
	createTripHandler "github.com/a-pelikh/tripgo/internal/http/trip/create"
	finishTripHandler "github.com/a-pelikh/tripgo/internal/http/trip/finish"
	getTripHandler "github.com/a-pelikh/tripgo/internal/http/trip/get"
	"github.com/a-pelikh/tripgo/internal/infra/kafka"
	"github.com/a-pelikh/tripgo/internal/infra/postgres"
	"github.com/a-pelikh/tripgo/internal/infra/postgres/transaction"
	"github.com/a-pelikh/tripgo/internal/infra/telemetry"
	"github.com/a-pelikh/tripgo/internal/positionhub"
	"github.com/a-pelikh/tripgo/internal/producer/tripevents"
	outboxRepository "github.com/a-pelikh/tripgo/internal/repository/outbox"
	positionRepository "github.com/a-pelikh/tripgo/internal/repository/position"
	"github.com/a-pelikh/tripgo/internal/repository/processedcommand"
	tripRepository "github.com/a-pelikh/tripgo/internal/repository/trip"
	createPosition "github.com/a-pelikh/tripgo/internal/usecase/position/create"
	listPositions "github.com/a-pelikh/tripgo/internal/usecase/position/list"
	createTrip "github.com/a-pelikh/tripgo/internal/usecase/trip/create"
	finishTrip "github.com/a-pelikh/tripgo/internal/usecase/trip/finish"
	getTrip "github.com/a-pelikh/tripgo/internal/usecase/trip/get"
	"github.com/a-pelikh/tripgo/internal/worker/outbox"
	positionWorker "github.com/a-pelikh/tripgo/internal/worker/positions"
)

type Container struct {
	Logger          *slog.Logger
	Server          *http.Server
	GRPCServer      *grpc.Server
	Hub             *positionhub.Hub
	PositionScanner *positionWorker.Scanner
	PositionQueue   *positionWorker.Queue
	PositionWorker  *positionWorker.Worker
	Outbox          *outbox.Publisher

	pool       *pgxpool.Pool
	telemetry  *telemetry.Telemetry
	pushClient *push.Client
	broker     *kafka.Client
	commands   *tripcommands.Handler
}

func New(ctx context.Context, cfg config.Config) (_ *Container, err error) {
	telemetrySDK, err := telemetry.New(ctx, cfg.Telemetry, cfg.LogLevel)
	if err != nil {
		return nil, fmt.Errorf("initialize telemetry: %w", err)
	}
	log := telemetrySDK.Logger()

	var pool *pgxpool.Pool
	var pushClient *push.Client
	var broker *kafka.Client
	defer func() {
		if err == nil {
			return
		}
		if broker != nil {
			broker.Close(ctx)
		}
		if pushClient != nil {
			pushClient.Close()
		}
		if pool != nil {
			pool.Close()
		}
		_ = telemetrySDK.Shutdown(ctx)
	}()

	pool, err = postgres.New(ctx, cfg.DB)
	if err != nil {
		return nil, fmt.Errorf("initialize postgres: %w", err)
	}

	txManager := transaction.New(log, pool, cfg.DB.QueryTimeout)
	trips := tripRepository.New(pool, cfg.DB.QueryTimeout)
	positions := positionRepository.New(pool, cfg.DB.QueryTimeout)
	tripObserver, err := telemetry.NewTripObserver(telemetrySDK.Meter(), log)
	if err != nil {
		return nil, fmt.Errorf("initialize trip telemetry: %w", err)
	}

	spec, err := api.GetSpec()
	if err != nil {
		return nil, fmt.Errorf("load OpenAPI spec: %w", err)
	}
	httpMetrics, err := middleware.NewHTTPMetrics(telemetrySDK.Meter())
	if err != nil {
		return nil, fmt.Errorf("initialize HTTP metrics: %w", err)
	}

	queue := positionWorker.NewQueue(cfg.PositionScan.QueueSize)
	scanner, err := positionWorker.NewScanner(cfg.PositionScan, positions, queue, log, telemetrySDK.Meter())
	if err != nil {
		return nil, fmt.Errorf("initialize position scanner: %w", err)
	}
	pushClient, err = push.New(cfg.Push, cfg.Retry, log, telemetrySDK.Meter())
	if err != nil {
		return nil, fmt.Errorf("initialize push client: %w", err)
	}
	worker, err := positionWorker.NewWorker(queue, positions, pushClient, cfg.Push.RequestTimeout, log, telemetrySDK.Meter())
	if err != nil {
		return nil, fmt.Errorf("initialize position worker: %w", err)
	}

	broker, err = kafka.New(cfg.Kafka, cfg.Retry, log, telemetrySDK.Meter())
	if err != nil {
		return nil, fmt.Errorf("initialize Kafka: %w", err)
	}
	events, err := tripevents.New(broker, cfg.Kafka.EventsTopic, cfg.Kafka.RequestTimeout, log, telemetrySDK.Meter())
	if err != nil {
		return nil, fmt.Errorf("initialize trip events: %w", err)
	}
	pending := outboxRepository.New(pool, cfg.DB.QueryTimeout)
	publisher, err := outbox.New(cfg.Outbox, cfg.Retry, txManager, pending, events, log, telemetrySDK.Meter())
	if err != nil {
		return nil, fmt.Errorf("initialize outbox publisher: %w", err)
	}
	hub := positionhub.New(64)
	createTripUseCase := createTrip.New(txManager, trips, tripObserver)
	getTripUseCase := getTrip.New(trips)
	finishTripUseCase := finishTrip.New(txManager, trips, completionOutbox{pending}, completionObserver{tripObserver, hub})
	createPositionUseCase := positionNotifier{createPosition.New(txManager, positions, worker, tripObserver), hub}
	listPositionsUseCase := listPositions.New(positions)

	commandUseCase := createTrip.NewCommand(createTripUseCase, processedcommand.New(cfg.DB.QueryTimeout))
	commands, err := tripcommands.New(commandUseCase, broker, cfg.Kafka.DLQTopic, log, telemetrySDK.Meter())
	if err != nil {
		return nil, fmt.Errorf("initialize trip commands: %w", err)
	}
	grpcServer, err := tripGRPC.New(log, telemetrySDK.Meter(), createTripUseCase, getTripUseCase,
		finishTripUseCase, createPositionUseCase, listPositionsUseCase, hub)
	if err != nil {
		return nil, fmt.Errorf("initialize gRPC server: %w", err)
	}

	createHandler := createTripHandler.New(log, createTripUseCase)
	getHandler := getTripHandler.New(log, getTripUseCase)
	finishHandler := finishTripHandler.New(log, finishTripUseCase)
	healthHandler := health.New()
	readyHandler := ready.New(trips)
	createPoint := createPositionHandler.New(log, createPositionUseCase)
	listPoints := listPositionsHandler.New(log, listPositionsUseCase)

	router := httpTransport.NewRouter(createHandler, getHandler, finishHandler, healthHandler, readyHandler, createPoint, listPoints)

	handler := router
	handler = middleware.Validate(spec, handler)
	handler = httpMetrics.Wrap(handler)
	handler = middleware.Logging(log, handler)
	handler = middleware.Tracing(handler)
	handler = middleware.Recover(log, handler)

	return &Container{
		GRPCServer:      grpcServer,
		Hub:             hub,
		broker:          broker,
		commands:        commands,
		PositionWorker:  worker,
		Outbox:          publisher,
		pushClient:      pushClient,
		PositionScanner: scanner,
		PositionQueue:   queue,
		Logger:          log,
		pool:            pool,
		telemetry:       telemetrySDK,
		Server: &http.Server{
			Addr:              cfg.HTTP.Addr,
			Handler:           handler,
			ReadTimeout:       cfg.HTTP.ReadTimeout,
			ReadHeaderTimeout: cfg.HTTP.ReadHeaderTimeout,
			WriteTimeout:      cfg.HTTP.WriteTimeout,
			IdleTimeout:       cfg.HTTP.IdleTimeout,
		},
	}, nil
}

func (c *Container) Consume(ctx, workCtx context.Context) {
	c.broker.Run(ctx, workCtx, c.commands)
}

func (c *Container) Close(ctx context.Context) error {
	c.Hub.Close()
	c.pushClient.Close()
	err := c.telemetry.Shutdown(ctx)
	c.broker.Close(ctx)
	c.pool.Close()
	return err
}
