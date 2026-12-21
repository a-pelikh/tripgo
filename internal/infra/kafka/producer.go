package kafka

import (
	"context"
	"errors"
	"net"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/a-pelikh/tripgo/internal/infra/retry"
)

//go:generate go run go.uber.org/mock/mockgen@v0.6.0 -source ${GOFILE} -destination producer_mocks_test.go -package ${GOPACKAGE}

type brokerProducer interface {
	Produce(ctx context.Context, record *kgo.Record, done func(*kgo.Record, error))
}

func (c *Client) Produce(ctx context.Context, r *kgo.Record) error {
	return publish(ctx, c.broker, *r, c.retry, c.requestTimeout)
}

func publish(ctx context.Context, broker brokerProducer, record kgo.Record, policy retry.Config, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if record.Timestamp.IsZero() {
		record.Timestamp = time.Now()
	}
	return policy.Do(ctx, func(ctx context.Context) error {
		// franz-go заполняет служебные поля записи. Идентификатор события,
		// время и содержимое должны оставаться одинаковыми для всех попыток.
		attempt := record
		// Ответ брокера может прийти уже после дедлайна. Буфер позволяет
		// callback завершиться, даже если вызывающая сторона ушла.
		done := make(chan error, 1)
		broker.Produce(ctx, &attempt, func(_ *kgo.Record, err error) { done <- err })
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-done:
			if retryable(err) {
				return retry.Transient(err)
			}
			return err
		}
	})
}

func retryable(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var kafkaErr *kerr.Error
	if errors.As(err, &kafkaErr) {
		// Как и franz-go, не отправляем повторно повреждённую запись.
		return kafkaErr.Retriable && kafkaErr != kerr.CorruptMessage
	}
	var netErr net.Error
	return errors.Is(err, kgo.ErrRecordTimeout) || errors.Is(err, kgo.ErrRecordRetries) ||
		errors.Is(err, kgo.ErrMaxBuffered) || kgo.IsRetryableBrokerErr(err) || errors.Is(err, syscall.ECONNREFUSED) ||
		(errors.As(err, &netErr) && netErr.Timeout())
}
