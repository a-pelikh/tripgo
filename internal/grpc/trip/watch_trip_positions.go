package trip

import (
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	tripv1 "github.com/a-pelikh/tripgo/internal/generated/trip/v1"
)

type positionHub interface {
	Subscribe(id domainTrip.ID) (positions <-chan domainTrip.Position, done <-chan struct{}, unsubscribe func())
}

func (s *tripService) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	id, err := parseTripID(req.GetTripId())
	if err != nil {
		return err
	}

	// Подписываемся до чтения статуса, чтобы не пропустить одновременный finish.
	points, done, unsubscribe := s.hub.Subscribe(id)
	defer unsubscribe()
	ctx := stream.Context()
	entity, err := s.get.Execute(ctx, id)
	if err != nil {
		return err
	}
	if entity.Status() == domainTrip.StatusCompleted {
		return nil
	}
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}

	// Send может ждать свободного окна HTTP/2. При переполнении буфера или
	// завершении поездки возврат из RPC прервёт заблокированный Send в gRPC.
	result := make(chan error, 1)
	go func() { result <- sendPositions(stream, points, done) }()
	select {
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-done:
		return nil
	case err := <-result:
		return err
	}
}

func sendPositions(stream grpc.ServerStreamingServer[tripv1.Position], points <-chan domainTrip.Position, done <-chan struct{}) error {
	for {
		select {
		case <-done:
			return nil
		case <-stream.Context().Done():
			return status.FromContextError(stream.Context().Err()).Err()
		case point, ok := <-points:
			if !ok {
				return nil
			}
			if err := stream.Send(toProtoPosition(point)); err != nil {
				return err
			}
		}
	}
}
