package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type Config struct {
	Brokers       []string `env:"BROKER_BROKERS,required,notEmpty" envSeparator:","`
	EventsTopic   string   `env:"TRIP_EVENTS_TOPIC,required,notEmpty"`
	CommandsTopic string   `env:"TRIP_COMMANDS_TOPIC,required,notEmpty"`
	DLQTopic      string   `env:"TRIP_COMMANDS_DLQ_TOPIC,required,notEmpty"`
	Group         string   `env:"CONSUMER_GROUP,required,notEmpty"`
}

type Client struct {
	broker *kgo.Client
	log    *slog.Logger
}

func New(cfg Config, log *slog.Logger, meter metric.Meter) (*Client, error) {
	// Подключение ленивое. Недоступный брокер не мешает запуску HTTP и gRPC.
	broker, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.CommandsTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.AllowIdempotentProduceCancellation(),
		kgo.RecordDeliveryTimeout(2*time.Second),
		kgo.DialTimeout(2*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("configure Kafka: %w", err)
	}
	if err := registerLag(meter, broker, cfg, log); err != nil {
		broker.Close()
		return nil, err
	}
	return &Client{broker: broker, log: log.With("component", "kafka")}, nil
}

func registerLag(meter metric.Meter, broker *kgo.Client, cfg Config, log *slog.Logger) error {
	admin := kadm.NewClient(broker)
	attrs := metric.WithAttributes(attribute.String("group", cfg.Group), attribute.String("topic", cfg.CommandsTopic))
	_, err := meter.Int64ObservableGauge("tripgo.consumer.lag", metric.WithInt64Callback(func(ctx context.Context, o metric.Int64Observer) error {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		groups, err := admin.Lag(ctx, cfg.Group)
		if err == nil {
			err = groups.Error()
		}
		if err != nil {
			// Нет данных для измерения. Не подменяем их нулём и не прерываем
			// сбор остальных метрик во время сбоя брокера.
			log.WarnContext(ctx, "consumer lag unavailable", "error", err)
			return nil
		}
		var total int64
		for _, part := range groups[cfg.Group].Lag[cfg.CommandsTopic] {
			if part.Err != nil {
				log.WarnContext(ctx, "partition lag unavailable", "error", part.Err)
				return nil
			}
			total += part.Lag
		}
		o.Observe(total, attrs)
		return nil
	}))
	return err
}

func (c *Client) Produce(ctx context.Context, r *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return c.broker.ProduceSync(ctx, r).FirstErr()
}

func (c *Client) Close(ctx context.Context) {
	c.broker.AllowRebalance()
	if err := c.broker.LeaveGroupContext(ctx); err != nil {
		c.log.WarnContext(ctx, "failed to leave Kafka consumer group", "error", err)
	}
	c.broker.Close()
}
