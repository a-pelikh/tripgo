package push

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"path"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	pushv1 "github.com/a-pelikh/tripgo/internal/generated/push/v1"
)

type Client struct {
	conn     *grpc.ClientConn
	service  pushv1.PushServiceClient
	timeout  time.Duration
	logger   *slog.Logger
	requests metric.Int64Counter
	duration metric.Float64Histogram
}

func New(addr string, timeout time.Duration, logger *slog.Logger, meter metric.Meter) (*Client, error) {
	if _, _, err := net.SplitHostPort(addr); err != nil {
		return nil, fmt.Errorf("PUSH_GRPC_ADDR must be host:port: %w", err)
	}
	// tripgoctl выдаёт готовый адрес. Передаём его net.Dialer напрямую,
	// чтобы поиск DNS-конфигурации gRPC не расходовал таймаут первого RPC.
	return newClient("passthrough:///"+addr, timeout, logger, meter)
}

func newClient(addr string, timeout time.Duration, logger *slog.Logger, meter metric.Meter, opts ...grpc.DialOption) (*Client, error) {
	requests, err := meter.Int64Counter("tripgo.push.requests")
	if err != nil {
		return nil, fmt.Errorf("create push requests counter: %w", err)
	}
	duration, err := meter.Float64Histogram("rpc.client.duration", metric.WithUnit("ms"))
	if err != nil {
		return nil, fmt.Errorf("create gRPC client duration histogram: %w", err)
	}
	opts = append(opts,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler(otelgrpc.WithMeterProvider(metricnoop.NewMeterProvider()))),
	)
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("create push connection: %w", err)
	}
	return &Client{
		conn:     conn,
		service:  pushv1.NewPushServiceClient(conn),
		timeout:  timeout,
		logger:   logger.With("component", "push_client"),
		requests: requests,
		duration: duration,
	}, nil
}

func (c *Client) RequestPosition(ctx context.Context, tripID domainTrip.ID, driverID domainTrip.DriverID) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	request := &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: uuid.UUID(driverID).String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": uuid.UUID(tripID).String()},
	}
	start := time.Now()
	_, err := c.service.SendPush(ctx, request)
	code := status.Code(err)
	c.duration.Record(ctx, float64(time.Since(start))/float64(time.Millisecond), metric.WithAttributes(
		attribute.String("rpc.method", path.Base(pushv1.PushService_SendPush_FullMethodName)),
		attribute.Int("rpc.grpc.status_code", int(code)),
	))
	c.requests.Add(ctx, 1, metric.WithAttributes(attribute.String("grpc_code", code.String())))
	if err != nil {
		c.logger.ErrorContext(ctx, "push service call failed", "request_id", request.RequestId, "grpc_code", code.String(), "error", err)
		return fmt.Errorf("send position request: %w", err)
	}
	return nil
}

func (c *Client) Close() {
	if err := c.conn.Close(); err != nil {
		c.logger.Error("failed to close push connection", "error", err)
	}
}
