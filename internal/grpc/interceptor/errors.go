package interceptor

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/a-pelikh/tripgo/internal/domain/trip"
)

const internalMessage = "internal server error"

func domainErrors(logger *slog.Logger) middleware {
	return func(ctx context.Context, method string, next func() error) error {
		err := next()
		if err == nil {
			return nil
		}

		var invalid trip.ValidationError
		switch {
		case errors.As(err, &invalid):
			return status.Error(codes.InvalidArgument, invalid.Error())
		case errors.Is(err, trip.ErrTripNotFound):
			return status.Error(codes.NotFound, trip.ErrTripNotFound.Error())
		case errors.Is(err, trip.ErrTripCompleted):
			return status.Error(codes.FailedPrecondition, trip.ErrTripCompleted.Error())
		case errors.Is(err, trip.ErrDriverBusy):
			return status.Error(codes.AlreadyExists, trip.ErrDriverBusy.Error())
		}
		// Встроенные health и reflection уже возвращают gRPC-статусы.
		if _, ok := status.FromError(err); ok {
			return err
		}
		logger.ErrorContext(ctx, "gRPC request failed", "method", method, "error", err)
		return status.Error(codes.Internal, internalMessage)
	}
}
