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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	pushv1 "github.com/a-pelikh/tripgo/internal/generated/push/v1"
	"github.com/a-pelikh/tripgo/internal/infra/breaker"
	"github.com/a-pelikh/tripgo/internal/infra/ratelimit"
	"github.com/a-pelikh/tripgo/internal/infra/retry"
)

type Config struct {
	Addr           string        `env:"PUSH_GRPC_ADDR,required,notEmpty"`
	RequestTimeout time.Duration `env:"PUSH_REQUEST_TIMEOUT" envDefault:"1s"`
	RateLimit      ratelimit.Config
	Breaker        breaker.Config
}

func (cfg Config) Validate() error {
	if _, _, err := net.SplitHostPort(cfg.Addr); err != nil {
		return fmt.Errorf("PUSH_GRPC_ADDR must be host:port: %w", err)
	}
	if cfg.RequestTimeout <= 0 {
		return fmt.Errorf("PUSH_REQUEST_TIMEOUT must be positive")
	}
	if err := cfg.RateLimit.Validate(); err != nil {
		return err
	}
	return cfg.Breaker.Validate()
}

//go:generate go run go.uber.org/mock/mockgen@v0.6.0 -destination mocks_test.go -package ${GOPACKAGE} github.com/a-pelikh/tripgo/internal/generated/push/v1 PushServiceClient

type Client struct {
	retry    retry.Config
	limiter  *ratelimit.Limiter
	breaker  *breaker.Breaker
	conn     *grpc.ClientConn
	service  pushv1.PushServiceClient
	timeout  time.Duration
	logger   *slog.Logger
	requests metric.Int64Counter
	duration metric.Float64Histogram
}

func New(cfg Config, policy retry.Config, logger *slog.Logger, meter metric.Meter) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	// Передаём адрес tripgoctl напрямую net.Dialer без DNS-резолвера gRPC.
	return newClient(cfg, policy, logger, meter)
}

func newClient(cfg Config, policy retry.Config, logger *slog.Logger, meter metric.Meter, opts ...grpc.DialOption) (*Client, error) {
	limiter, err := ratelimit.New(cfg.RateLimit, meter)
	if err != nil {
		return nil, fmt.Errorf("create push limiter: %w", err)
	}
	cb, err := breaker.New(cfg.Breaker, meter)
	if err != nil {
		return nil, fmt.Errorf("create push breaker: %w", err)
	}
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
	conn, err := grpc.NewClient("passthrough:///"+cfg.Addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("create push connection: %w", err)
	}
	return &Client{
		conn:     conn,
		service:  pushv1.NewPushServiceClient(conn),
		timeout:  cfg.RequestTimeout,
		retry:    policy,
		breaker:  cb,
		limiter:  limiter,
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
	var last error
	err := c.retry.Do(ctx, func(ctx context.Context) error {
		if last != nil {
			c.logger.WarnContext(ctx, "retrying push", "request_id", request.RequestId, "grpc_code", status.Code(last).String())
		}
		last = c.send(ctx, request)
		return last
	})
	if err != nil {
		log := c.logger.With("trip_id", request.Data["trip_id"], "request_id", request.RequestId)
		if st, ok := status.FromError(err); ok {
			log = log.With("grpc_code", st.Code().String())
		}
		log.WarnContext(ctx, "failed to request position", "error", err)
		return fmt.Errorf("send position request: %w", err)
	}
	return nil
}

func (c *Client) send(ctx context.Context, request *pushv1.SendPushRequest) error {
	done, err := c.breaker.Allow(ctx)
	if err != nil {
		return err
	}
	if err := c.limiter.Allow(ctx); err != nil {
		done(breaker.Ignored)
		return err
	}

	var header, trailer metadata.MD
	start := time.Now()
	_, err = c.service.SendPush(ctx, request, grpc.Header(&header), grpc.Trailer(&trailer))
	code := status.Code(err)
	c.duration.Record(ctx, float64(time.Since(start))/float64(time.Millisecond), metric.WithAttributes(
		attribute.String("rpc.method", path.Base(pushv1.PushService_SendPush_FullMethodName)),
		attribute.Int("rpc.grpc.status_code", int(code)),
	))
	c.requests.Add(ctx, 1, metric.WithAttributes(attribute.String("grpc_code", code.String())))
	if err == nil {
		done(breaker.Success)
		return nil
	}
	switch code {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		if open := done(breaker.Failure); open {
			return err
		}
		if code == codes.ResourceExhausted {
			if delay, ok := retryAfter(header, trailer); ok {
				return retry.After(err, delay)
			}
		}
		return retry.Transient(err)
	default:
		done(breaker.Ignored)
		return err
	}
}

func (c *Client) Close() {
	if err := c.conn.Close(); err != nil {
		c.logger.Error("failed to close push connection", "error", err)
	}
}
