package push

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/a-pelikh/tripgo/internal/domain/trip"
	pushv1 "github.com/a-pelikh/tripgo/internal/generated/push/v1"
	"github.com/a-pelikh/tripgo/internal/infra/breaker"
	"github.com/a-pelikh/tripgo/internal/infra/ratelimit"
	"github.com/a-pelikh/tripgo/internal/infra/retry"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func testConfig() (Config, retry.Config) {
	return Config{
		Addr: "push:9095", RequestTimeout: time.Second,
		RateLimit: ratelimit.Config{RPS: 1, Burst: 10},
		Breaker:   breaker.Config{Failures: 5, OpenTimeout: time.Minute, Successes: 2},
	}, retry.Config{MaxAttempts: 3, Initial: 100 * time.Millisecond, Multiplier: 2, Max: 2 * time.Second}
}

func expectFailures(t *testing.T, calls int, code codes.Code, header, trailer string) *MockPushServiceClient {
	t.Helper()
	service := NewMockPushServiceClient(gomock.NewController(t))
	var id string
	service.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).Times(calls).
		DoAndReturn(func(_ context.Context, r *pushv1.SendPushRequest, options ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
			if r.RequestId == "" || (id != "" && r.RequestId != id) {
				t.Fatalf("inconsistent request_id: %q, previous %q", r.RequestId, id)
			}
			id = r.RequestId
			for _, option := range options {
				switch opt := option.(type) {
				case grpc.HeaderCallOption:
					*opt.HeaderAddr = metadata.Pairs("retry-after", header)
				case grpc.TrailerCallOption:
					*opt.TrailerAddr = metadata.Pairs("retry-after", trailer)
				}
			}
			return nil, status.Error(code, "push failed")
		})
	return service
}

func fakeClient(t *testing.T, cfg Config, policy retry.Config, service *MockPushServiceClient) *Client {
	t.Helper()
	cb, err := breaker.New(cfg.Breaker, noop.Meter{})
	if err != nil {
		t.Fatal(err)
	}
	limiter, err := ratelimit.New(cfg.RateLimit, noop.Meter{})
	if err != nil {
		t.Fatal(err)
	}
	return &Client{
		service: service, timeout: cfg.RequestTimeout, retry: policy, breaker: cb, limiter: limiter,
		logger: slog.New(slog.DiscardHandler), requests: noop.Int64Counter{}, duration: noop.Float64Histogram{},
	}
}

func TestPushAttempts(t *testing.T) {
	for _, tc := range []struct {
		name            string
		code            codes.Code
		header, trailer string
		calls           int
		elapsed         time.Duration
	}{
		{"invalid", codes.InvalidArgument, "", "", 1, 0},
		{"denied", codes.PermissionDenied, "", "", 1, 0},
		{"unavailable", codes.Unavailable, "5", "", 3, 300 * time.Millisecond},
		{"timeout", codes.DeadlineExceeded, "", "", 3, 300 * time.Millisecond},
		{"invalid retry-after", codes.ResourceExhausted, "-1", "", 3, 300 * time.Millisecond},
		{"header", codes.ResourceExhausted, "3", "", 3, 6 * time.Second},
		{"trailer", codes.ResourceExhausted, "", "1", 3, 2 * time.Second},
		{"zero", codes.ResourceExhausted, "0", "", 3, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg, policy := testConfig()
				cfg.RequestTimeout = 10 * time.Second
				service := expectFailures(t, tc.calls, tc.code, tc.header, tc.trailer)
				client := fakeClient(t, cfg, policy, service)
				start := time.Now()
				err := client.RequestPosition(t.Context(), trip.ID(uuid.New()), trip.DriverID(uuid.New()))
				if status.Code(err) != tc.code || time.Since(start) != tc.elapsed {
					t.Fatalf("elapsed %v, err %v", time.Since(start), err)
				}
			})
		})
	}
}

func TestPushTaskDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, policy := testConfig()
		service := expectFailures(t, 1, codes.ResourceExhausted, "", time.Now().Add(time.Hour).UTC().Format(http.TimeFormat))
		client := fakeClient(t, cfg, policy, service)
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
		defer cancel()
		err := client.RequestPosition(ctx, trip.ID(uuid.New()), trip.DriverID(uuid.New()))
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 400*time.Millisecond {
			t.Fatalf("elapsed %v, err %v", time.Since(start), err)
		}
	})
}

func TestEveryAttemptRequiresToken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, policy := testConfig()
		cfg.RateLimit.Burst = 1
		service := expectFailures(t, 1, codes.Unavailable, "", "")
		client := fakeClient(t, cfg, policy, service)
		err := client.RequestPosition(t.Context(), trip.ID(uuid.New()), trip.DriverID(uuid.New()))
		if !errors.Is(err, ratelimit.ErrLimited) {
			t.Fatalf("err %v", err)
		}
	})
}

func TestOpenBreakerSkipsNetworkAndBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, policy := testConfig()
		cfg.Breaker.Failures = 1
		service := expectFailures(t, 1, codes.Unavailable, "", "")
		client := fakeClient(t, cfg, policy, service)
		start := time.Now()
		if err := client.RequestPosition(t.Context(), trip.ID(uuid.New()), trip.DriverID(uuid.New())); status.Code(err) != codes.Unavailable {
			t.Fatal(err)
		}
		err := client.RequestPosition(t.Context(), trip.ID(uuid.New()), trip.DriverID(uuid.New()))
		if !errors.Is(err, breaker.ErrOpen) || time.Since(start) != 0 {
			t.Fatalf("elapsed %v, err %v", time.Since(start), err)
		}
	})
}

func TestPushDeadlineIncludesRPCAndBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, policy := testConfig()
		service := NewMockPushServiceClient(gomock.NewController(t))
		start := time.Now()
		// Первая попытка занимает 600 мс. После паузы 100 мс второй RPC
		// получает только оставшиеся 300 мс исходного бюджета задачи.
		gomock.InOrder(
			service.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(context.Context, *pushv1.SendPushRequest, ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
					<-time.After(600 * time.Millisecond)
					return nil, status.Error(codes.Unavailable, "unavailable")
				}),
			service.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(ctx context.Context, _ *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
					deadline, ok := ctx.Deadline()
					if !ok || time.Until(deadline) != 300*time.Millisecond {
						t.Fatalf("remaining budget = %v", time.Until(deadline))
					}
					<-ctx.Done()
					return nil, status.FromContextError(ctx.Err()).Err()
				}),
		)
		client := fakeClient(t, cfg, policy, service)
		err := client.RequestPosition(t.Context(), trip.ID(uuid.New()), trip.DriverID(uuid.New()))
		if status.Code(err) != codes.DeadlineExceeded || time.Since(start) != cfg.RequestTimeout {
			t.Fatalf("elapsed %v, err %v", time.Since(start), err)
		}
	})
}
