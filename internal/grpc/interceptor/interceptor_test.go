package interceptor

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRecoverPanic(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	info := &grpc.UnaryServerInfo{FullMethod: "/tripgo.trip.v1.TripService/GetTrip"}
	const details = "private panic details"
	response, err := recoverPanic(logger).unary(t.Context(), nil, info, func(context.Context, any) (any, error) {
		panic(details)
	})
	if response != nil || status.Code(err) != codes.Internal || strings.Contains(err.Error(), details) {
		t.Fatalf("panic response: %v, %v", response, err)
	}
	if !strings.Contains(logs.String(), details) || !strings.Contains(logs.String(), info.FullMethod) {
		t.Errorf("missing panic details in log: %s", logs.String())
	}
}
