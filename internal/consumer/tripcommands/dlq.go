package tripcommands

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/a-pelikh/tripgo/internal/domain/trip"
)

func failureReason(err error) string {
	var invalid trip.ValidationError
	switch {
	case errors.As(err, &invalid):
		return "validation"
	case errors.Is(err, trip.ErrDriverBusy):
		return "driver_busy"
	default:
		return "processing_error"
	}
}

func (h *Handler) deadLetter(ctx context.Context, record *kgo.Record, reason string, cause error) error {
	span := trace.SpanFromContext(ctx)
	span.RecordError(cause)
	span.SetStatus(codes.Error, reason)
	log := h.logger.With("topic", record.Topic, "partition", record.Partition, "offset", record.Offset,
		"dlq_topic", h.dlqTopic, "reason", reason, "error", cause)
	if err := h.dlq.Produce(ctx, deadLetterRecord(record, h.dlqTopic, reason, cause)); err != nil {
		span.RecordError(err)
		h.recordResult(ctx, "error")
		log.ErrorContext(ctx, "failed to send trip command to DLQ", "dlq_error", err)
		return fmt.Errorf("send command to DLQ: %w", err)
	}
	h.recordResult(ctx, "dlq")
	log.ErrorContext(ctx, "trip command sent to DLQ")
	return nil
}

func deadLetterRecord(src *kgo.Record, topic, reason string, cause error) *kgo.Record {
	headers := make([]kgo.RecordHeader, 0, len(src.Headers)+6)
	for _, header := range src.Headers {
		headers = append(headers, kgo.RecordHeader{Key: header.Key, Value: bytes.Clone(header.Value)})
	}
	headers = append(headers,
		kgo.RecordHeader{Key: "dlq.reason", Value: []byte(reason)},
		kgo.RecordHeader{Key: "dlq.error", Value: []byte(cause.Error())},
		kgo.RecordHeader{Key: "dlq.original_topic", Value: []byte(src.Topic)},
		kgo.RecordHeader{Key: "dlq.original_partition", Value: []byte(strconv.FormatInt(int64(src.Partition), 10))},
		kgo.RecordHeader{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(src.Offset, 10))},
		kgo.RecordHeader{Key: "dlq.occurred_at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
	)
	return &kgo.Record{Topic: topic, Key: bytes.Clone(src.Key), Value: bytes.Clone(src.Value), Headers: headers}
}
