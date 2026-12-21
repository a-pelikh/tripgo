package interceptor

import (
	"context"
	"fmt"
	"log/slog"
	"path"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Unary- и streaming-вызовы должны одинаково обрабатывать ошибки и собирать метрики.
type middleware func(ctx context.Context, method string, next func() error) error

func (m middleware) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	var response any
	err := m(ctx, info.FullMethod, func() error {
		var err error
		response, err = handler(ctx, req)
		return err
	})
	return response, err
}

func (m middleware) stream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	return m(stream.Context(), info.FullMethod, func() error { return handler(srv, stream) })
}

func Options(logger *slog.Logger, meter metric.Meter) ([]grpc.ServerOption, error) {
	calls, err := meter.Int64Counter("tripgo.grpc.requests")
	if err != nil {
		return nil, fmt.Errorf("create gRPC request counter: %w", err)
	}
	duration, err := meter.Float64Histogram("rpc.server.duration", metric.WithUnit("ms"))
	if err != nil {
		return nil, fmt.Errorf("create gRPC server duration histogram: %w", err)
	}
	chain := []middleware{logging(logger), metrics(calls, duration), tracing, recoverPanic(logger), domainErrors(logger)}
	unary := make([]grpc.UnaryServerInterceptor, len(chain))
	stream := make([]grpc.StreamServerInterceptor, len(chain))
	for i, m := range chain {
		unary[i], stream[i] = m.unary, m.stream
	}
	return []grpc.ServerOption{
		// otelgrpc отвечает за трассировку. Гистограмму из каталога записывает metrics.
		grpc.StatsHandler(otelgrpc.NewServerHandler(otelgrpc.WithMeterProvider(metricnoop.NewMeterProvider()))),
		grpc.ChainUnaryInterceptor(unary...),
		grpc.ChainStreamInterceptor(stream...),
	}, nil
}

func logging(logger *slog.Logger) middleware {
	return func(ctx context.Context, method string, next func() error) error {
		start := time.Now()
		err := next()
		logger.InfoContext(ctx, "gRPC request handled", "method", method, "grpc_code", status.Code(err).String(),
			"duration_ms", time.Since(start).Milliseconds())
		return err
	}
}

func metrics(calls metric.Int64Counter, duration metric.Float64Histogram) middleware {
	return func(ctx context.Context, method string, next func() error) error {
		start := time.Now()
		err := next()
		code := status.Code(err)
		duration.Record(ctx, float64(time.Since(start))/float64(time.Millisecond), metric.WithAttributes(
			attribute.String("rpc.method", path.Base(method)),
			attribute.Int("rpc.grpc.status_code", int(code)),
		))
		calls.Add(ctx, 1, metric.WithAttributes(
			attribute.String("rpc.method", method),
			attribute.String("grpc_code", code.String()),
		))
		return err
	}
}

// otelgrpc извлекает TraceContext из metadata и создаёт серверный спан.
// Здесь дополняем его ошибкой после преобразования в публичный gRPC-статус.
func tracing(ctx context.Context, _ string, next func() error) error {
	err := next()
	if err != nil {
		trace.SpanFromContext(ctx).RecordError(err)
	}
	return err
}

func recoverPanic(logger *slog.Logger) middleware {
	return func(ctx context.Context, method string, next func() error) (err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				logger.ErrorContext(ctx, "gRPC panic recovered", "method", method, "panic", recovered, "stack", string(debug.Stack()))
				err = status.Error(codes.Internal, internalMessage)
			}
		}()
		return next()
	}
}
