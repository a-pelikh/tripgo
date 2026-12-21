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

	"github.com/a-pelikh/tripgo/internal/infra/retry"
)

type Config struct {
	Brokers        []string      `env:"BROKER_BROKERS,required,notEmpty" envSeparator:","`
	EventsTopic    string        `env:"TRIP_EVENTS_TOPIC,required,notEmpty"`
	CommandsTopic  string        `env:"TRIP_COMMANDS_TOPIC,required,notEmpty"`
	DLQTopic       string        `env:"TRIP_COMMANDS_DLQ_TOPIC,required,notEmpty"`
	Group          string        `env:"CONSUMER_GROUP,required,notEmpty"`
	RequestTimeout time.Duration `env:"BROKER_REQUEST_TIMEOUT" envDefault:"2s"`
	CommitTimeout  time.Duration `env:"BROKER_COMMIT_TIMEOUT" envDefault:"3s"`
}

func (cfg Config) Validate() error {
	// franz-go запрещает RecordDeliveryTimeout меньше одной секунды.
	if cfg.RequestTimeout < time.Second {
		return fmt.Errorf("BROKER_REQUEST_TIMEOUT must be at least 1s")
	}
	if cfg.CommitTimeout <= 0 {
		return fmt.Errorf("BROKER_COMMIT_TIMEOUT must be positive")
	}
	return nil
}

type Client struct {
	broker         *kgo.Client
	log            *slog.Logger
	retry          retry.Config
	requestTimeout time.Duration
	commitTimeout  time.Duration
}

func New(cfg Config, retryConfig retry.Config, log *slog.Logger, meter metric.Meter) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	// Подключение ленивое. Недоступный брокер не мешает запуску HTTP и gRPC.
	broker, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.CommandsTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.AllowIdempotentProduceCancellation(),
		// Повторами публикации управляет общая политика сервиса.
		kgo.RecordRetries(0),
		kgo.RecordDeliveryTimeout(cfg.RequestTimeout),
		kgo.ProducerLinger(0),
		kgo.DialTimeout(cfg.RequestTimeout),
	)
	if err != nil {
		return nil, fmt.Errorf("configure Kafka: %w", err)
	}
	if err := registerLag(meter, broker, cfg, log); err != nil {
		broker.Close()
		return nil, err
	}
	return &Client{
		broker:         broker,
		log:            log.With("component", "kafka"),
		retry:          retryConfig,
		requestTimeout: cfg.RequestTimeout,
		commitTimeout:  cfg.CommitTimeout,
	}, nil
}

func registerLag(meter metric.Meter, broker *kgo.Client, cfg Config, log *slog.Logger) error {
	admin := kadm.NewClient(broker)
	attrs := metric.WithAttributes(attribute.String("group", cfg.Group), attribute.String("topic", cfg.CommandsTopic))
	_, err := meter.Int64ObservableGauge("tripgo.consumer.lag", metric.WithInt64Callback(func(ctx context.Context, o metric.Int64Observer) error {
		ctx, cancel := context.WithTimeout(ctx, cfg.RequestTimeout)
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

func (c *Client) Close(ctx context.Context) {
	c.broker.AllowRebalance()
	if err := c.broker.LeaveGroupContext(ctx); err != nil {
		c.log.WarnContext(ctx, "failed to leave Kafka consumer group", "error", err)
	}
	c.broker.Close()
}
