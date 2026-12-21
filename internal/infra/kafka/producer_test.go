package kafka

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/a-pelikh/tripgo/internal/infra/retry"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func testPolicy() retry.Config {
	return retry.Config{MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2}
}

func TestConfigTimeouts(t *testing.T) {
	for _, cfg := range []Config{
		{RequestTimeout: time.Millisecond, CommitTimeout: time.Second},
		{RequestTimeout: time.Second, CommitTimeout: 0},
	} {
		if err := cfg.Validate(); err == nil {
			t.Errorf("accepted invalid config %+v", cfg)
		}
	}
	cfg := Config{RequestTimeout: time.Second, CommitTimeout: time.Second}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestPublishRetriesSameEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		broker := NewMockbrokerProducer(gomock.NewController(t))
		start := time.Now()
		event := kgo.Record{
			Topic:   "events",
			Key:     []byte("trip"),
			Value:   []byte("body"),
			Headers: []kgo.RecordHeader{{Key: "event_id", Value: []byte("id")}},
		}
		want := event
		want.Timestamp = start
		broker.EXPECT().Produce(gomock.Any(), &want, gomock.Any()).Times(2).
			Do(func(_ context.Context, r *kgo.Record, done func(*kgo.Record, error)) {
				r.Partition = 42
				done(r, kerr.LeaderNotAvailable)
			})
		broker.EXPECT().Produce(gomock.Any(), &want, gomock.Any()).
			Do(func(_ context.Context, r *kgo.Record, done func(*kgo.Record, error)) {
				done(r, nil)
			})
		if err := publish(t.Context(), broker, event, testPolicy(), 2*time.Second); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed != 300*time.Millisecond {
			t.Fatalf("elapsed = %v, want 300ms", elapsed)
		}
	})
}

func TestPublishFailures(t *testing.T) {
	for _, tc := range []struct {
		err      error
		attempts int
	}{
		{fmt.Errorf("broker: %w", kerr.RequestTimedOut), 3},
		{kerr.ThrottlingQuotaExceeded, 3},
		{kgo.ErrRecordTimeout, 3},
		{kgo.ErrRecordRetries, 3},
		{kgo.ErrMaxBuffered, 3},
		{&net.OpError{Op: "dial", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}, 3},
		{&net.OpError{Op: "read", Err: os.ErrDeadlineExceeded}, 3},
		{kerr.CorruptMessage, 1},
		{kerr.MessageTooLarge, 1},
		{kerr.TopicAuthorizationFailed, 1},
		{kgo.ErrClientClosed, 1},
		{context.Canceled, 1},
		{context.DeadlineExceeded, 1},
		{errors.New("unexpected error"), 1},
	} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				broker := NewMockbrokerProducer(gomock.NewController(t))
				broker.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).Times(tc.attempts).
					Do(func(_ context.Context, r *kgo.Record, done func(*kgo.Record, error)) {
						done(r, tc.err)
					})
				err := publish(t.Context(), broker, kgo.Record{Topic: "dlq"}, testPolicy(), 2*time.Second)
				if !errors.Is(err, tc.err) {
					t.Errorf("got %v, want %v", err, tc.err)
				}
			})
		})
	}
}

func TestPublishDeadlineIncludesRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		broker := NewMockbrokerProducer(gomock.NewController(t))
		start := time.Now()
		const budget = 1500 * time.Millisecond
		var lateReply func(*kgo.Record, error)
		broker.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).
			Do(func(_ context.Context, r *kgo.Record, done func(*kgo.Record, error)) {
				time.AfterFunc(time.Second, func() { done(r, kerr.BrokerNotAvailable) })
			})
		broker.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).
			Do(func(ctx context.Context, _ *kgo.Record, done func(*kgo.Record, error)) {
				if deadline, ok := ctx.Deadline(); !ok || !deadline.Equal(start.Add(budget)) {
					t.Fatalf("unexpected deadline on retry: %v", deadline)
				}
				lateReply = done
			})
		err := publish(t.Context(), broker, kgo.Record{Topic: "events"}, testPolicy(), budget)
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != budget {
			t.Fatalf("got %v after %v", err, time.Since(start))
		}
		lateReply(nil, nil)
	})
}
