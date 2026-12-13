package trip

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
	tripv1 "github.com/a-pelikh/tripgo/internal/generated/trip/v1"
)

type subscription struct {
	points  chan domainTrip.Position
	done    chan struct{}
	removed chan struct{}
}

func newSubscription() *subscription {
	return &subscription{points: make(chan domainTrip.Position, 1), done: make(chan struct{}), removed: make(chan struct{})}
}

func (s *subscription) Subscribe(domainTrip.ID) (<-chan domainTrip.Position, <-chan struct{}, func()) {
	return s.points, s.done, func() { close(s.removed) }
}

func TestWatchTripPositions(t *testing.T) {
	const (
		positionAndFinish = "position and finish"
		cancelled         = "client cancellation"
		completed         = "completed before subscription"
		notFound          = "not found"
	)
	for _, event := range []string{positionAndFinish, cancelled, completed, notFound} {
		t.Run(event, func(t *testing.T) {
			check := goleak.IgnoreCurrent()
			t.Cleanup(func() { goleak.VerifyNone(t, check) })
			f := sample(t)
			if event == completed {
				if err := f.entity.Finish(f.point.RecordedAt); err != nil {
					t.Fatal(err)
				}
			}
			if event == notFound {
				f.fault = domainTrip.ErrTripNotFound
			}
			sub := newSubscription()
			client := tripv1.NewTripServiceClient(connect(t, f, sub))
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			req := &tripv1.WatchTripPositionsRequest{TripId: uuid.UUID(f.entity.ID()).String()}
			stream, err := client.WatchTripPositions(ctx, req)
			if err != nil {
				t.Fatal(err)
			}

			switch event {
			case positionAndFinish:
				if _, err := stream.Header(); err != nil {
					t.Fatal(err)
				}
				sub.points <- f.point
				point, err := stream.Recv()
				if err != nil || point.GetTripId() != req.TripId || point.GetId() != f.point.ID {
					t.Fatalf("received %v, %v", point, err)
				}
				close(sub.done)
				if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
					t.Errorf("finish: %v", err)
				}
			case cancelled:
				if _, err := stream.Header(); err != nil {
					t.Fatal(err)
				}
				cancel()
				if _, err := stream.Recv(); status.Code(err) != codes.Canceled {
					t.Errorf("client cancellation: %v", err)
				}
			case completed:
				if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
					t.Errorf("already completed: %v", err)
				}
			case notFound:
				if _, err := stream.Recv(); status.Code(err) != codes.NotFound {
					t.Errorf("unknown trip: %v", err)
				}
			}
			select {
			case <-sub.removed:
			case <-time.After(2 * time.Second):
				t.Error("subscription leaked")
			}
		})
	}
}

type blockedStream struct {
	grpc.ServerStreamingServer[tripv1.Position]
	ctx     context.Context
	started chan struct{}
}

func (s *blockedStream) Context() context.Context   { return s.ctx }
func (*blockedStream) SendHeader(metadata.MD) error { return nil }

func (s *blockedStream) Send(*tripv1.Position) error {
	close(s.started)
	<-s.ctx.Done()
	return s.ctx.Err()
}

func TestWatchSlowClient(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	stream := &blockedStream{ctx: ctx, started: make(chan struct{})}
	f := sample(t)
	sub := newSubscription()
	sub.points <- f.point
	req := &tripv1.WatchTripPositionsRequest{TripId: uuid.UUID(f.entity.ID()).String()}
	result := make(chan error, 1)
	go func() {
		service := tripService{hub: sub, get: byIDCase{fixture: f}}
		result <- service.WatchTripPositions(req, stream)
		cancel() // gRPC отменяет контекст после возврата из обработчика.
	}()
	select {
	case <-stream.started:
	case <-ctx.Done():
		t.Fatal("stream failed to start sending")
	}
	close(sub.done) // Хаб отключает клиента при переполнении его буфера.
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked Send prevented stream shutdown")
	}
}
