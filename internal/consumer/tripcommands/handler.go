package tripcommands

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type Handler struct {
	uc       useCase
	dlq      producer
	dlqTopic string
	logger   *slog.Logger
	consumed metric.Int64Counter
}

func New(uc useCase, dlq producer, dlqTopic string, log *slog.Logger, meter metric.Meter) (*Handler, error) {
	consumed, err := meter.Int64Counter("tripgo.commands.consumed", metric.WithUnit("{command}"))
	if err != nil {
		return nil, fmt.Errorf("create consumed commands counter: %w", err)
	}
	return &Handler{
		uc:       uc,
		dlq:      dlq,
		dlqTopic: dlqTopic,
		logger:   log.With("component", "trip_commands"),
		consumed: consumed,
	}, nil
}

// Handle разрешает коммит смещения только после обработки команды или подтверждения DLQ.
func (h *Handler) Handle(ctx context.Context, record *kgo.Record) error {
	carrier := make(propagation.MapCarrier, len(record.Headers))
	for _, header := range record.Headers {
		carrier.Set(header.Key, string(header.Value))
	}
	ctx = otel.GetTextMapPropagator().Extract(ctx, carrier)
	ctx, span := otel.Tracer("tripgo/tripcommands").Start(ctx, "consume",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("messaging.destination.name", record.Topic)),
	)
	defer span.End()

	var cmd command
	if err := json.Unmarshal(record.Value, &cmd); err != nil {
		return h.deadLetter(ctx, record, "decode_error", err)
	}
	duplicate, err := h.execute(ctx, &cmd)
	if err != nil {
		return h.deadLetter(ctx, record, failureReason(err), err)
	}
	result := "success"
	if duplicate {
		result = "duplicate"
	}
	h.recordResult(ctx, result)
	h.logger.InfoContext(ctx, "trip command processed", "command_id", cmd.CommandID.String(), "result", result)
	return nil
}

func (h *Handler) recordResult(ctx context.Context, result string) {
	h.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}
