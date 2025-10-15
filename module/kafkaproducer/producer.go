// Package kafkaproducer provides Kafka producer implementation for Things-Kit applications.
// It implements the messaging.Producer interface.
package kafkaproducer

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/spf13/viper"
	"github.com/things-kit/module/log"
	"github.com/things-kit/module/messaging"
	"go.uber.org/fx"
)

// ProducerModule provides the Kafka producer module to the application.
var ProducerModule = fx.Module("kafka-producer",
	fx.Provide(
		NewConfig,
		NewKafkaProducer,
		// Provide as messaging.Producer interface
		fx.Annotate(
			func(p *KafkaProducer) messaging.Producer { return p },
			fx.As(new(messaging.Producer)),
		),
	),
)

// Config holds the Kafka producer configuration.
type Config struct {
	Brokers                []string      `mapstructure:"brokers"`
	MaxAttempts            int           `mapstructure:"max_attempts"`
	BatchSize              int           `mapstructure:"batch_size"`
	BatchTimeout           time.Duration `mapstructure:"batch_timeout"`
	Compression            string        `mapstructure:"compression"` // none, gzip, snappy, lz4, zstd
	RequiredAcks           int           `mapstructure:"required_acks"` // -1 (all), 0 (none), 1 (leader)
	WriteTimeout           time.Duration `mapstructure:"write_timeout"`
	ReadTimeout            time.Duration `mapstructure:"read_timeout"`
	AllowAutoTopicCreation bool          `mapstructure:"allow_auto_topic_creation"`
}

// KafkaProducer implements the messaging.Producer interface using Kafka.
type KafkaProducer struct {
	writer *kafka.Writer
	logger log.Logger
	config *Config
}

// NewKafkaProducer creates a new Kafka producer.
func NewKafkaProducer(cfg *Config, logger log.Logger) (*KafkaProducer, error) {
	// Parse compression codec
	var compression kafka.Compression
	switch cfg.Compression {
	case "gzip":
		compression = kafka.Gzip
	case "snappy":
		compression = kafka.Snappy
	case "lz4":
		compression = kafka.Lz4
	case "zstd":
		compression = kafka.Zstd
	case "none", "":
		compression = kafka.Compression(0) // No compression
	default:
		return nil, fmt.Errorf("unsupported compression codec: %s", cfg.Compression)
	}

	// Create Kafka writer with configuration
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(cfg.Brokers...),
		Balancer:               &kafka.LeastBytes{},
		MaxAttempts:            cfg.MaxAttempts,
		BatchSize:              cfg.BatchSize,
		BatchTimeout:           cfg.BatchTimeout,
		Compression:            compression,
		RequiredAcks:           kafka.RequiredAcks(cfg.RequiredAcks),
		WriteTimeout:           cfg.WriteTimeout,
		ReadTimeout:            cfg.ReadTimeout,
		AllowAutoTopicCreation: cfg.AllowAutoTopicCreation,
	}

	logger.Info("Kafka producer initialized",
		log.Field{Key: "brokers", Value: cfg.Brokers},
		log.Field{Key: "compression", Value: cfg.Compression},
		log.Field{Key: "required_acks", Value: cfg.RequiredAcks},
	)

	return &KafkaProducer{
		writer: writer,
		logger: logger,
		config: cfg,
	}, nil
}

// Publish sends a single message to the specified topic.
func (p *KafkaProducer) Publish(ctx context.Context, topic string, key []byte, value []byte) error {
	msg := kafka.Message{
		Topic: topic,
		Key:   key,
		Value: value,
		Time:  time.Now(),
	}

	err := p.writer.WriteMessages(ctx, msg)
	if err != nil {
		p.logger.ErrorC(ctx, "Failed to publish message to Kafka", err,
			log.Field{Key: "topic", Value: topic},
			log.Field{Key: "key", Value: string(key)},
		)
		return fmt.Errorf("failed to publish message: %w", err)
	}

	p.logger.DebugC(ctx, "Message published successfully",
		log.Field{Key: "topic", Value: topic},
		log.Field{Key: "key", Value: string(key)},
	)

	return nil
}

// PublishBatch sends multiple messages to the specified topic efficiently.
func (p *KafkaProducer) PublishBatch(ctx context.Context, topic string, messages []messaging.Message) error {
	if len(messages) == 0 {
		return nil
	}

	// Convert messaging.Message to kafka.Message
	kafkaMessages := make([]kafka.Message, len(messages))
	for i, msg := range messages {
		kafkaMessages[i] = kafka.Message{
			Topic: topic,
			Key:   msg.Key,
			Value: msg.Value,
			Time:  time.Now(),
		}
	}

	err := p.writer.WriteMessages(ctx, kafkaMessages...)
	if err != nil {
		p.logger.ErrorC(ctx, "Failed to publish batch messages to Kafka", err,
			log.Field{Key: "topic", Value: topic},
			log.Field{Key: "message_count", Value: len(messages)},
		)
		return fmt.Errorf("failed to publish batch: %w", err)
	}

	p.logger.DebugC(ctx, "Batch messages published successfully",
		log.Field{Key: "topic", Value: topic},
		log.Field{Key: "message_count", Value: len(messages)},
	)

	return nil
}

// Close closes the producer and releases resources.
func (p *KafkaProducer) Close() error {
	p.logger.Info("Closing Kafka producer")

	if err := p.writer.Close(); err != nil {
		return fmt.Errorf("failed to close Kafka writer: %w", err)
	}

	return nil
}

// NewConfig creates a new Kafka producer configuration from Viper.
func NewConfig(v *viper.Viper) *Config {
	cfg := &Config{
		Brokers:                []string{"localhost:9092"},
		MaxAttempts:            3,
		BatchSize:              100,
		BatchTimeout:           time.Second,
		Compression:            "snappy",
		RequiredAcks:           -1, // Wait for all in-sync replicas
		WriteTimeout:           10 * time.Second,
		ReadTimeout:            10 * time.Second,
		AllowAutoTopicCreation: false,
	}

	// Load configuration from viper
	if v != nil {
		_ = v.UnmarshalKey("kafka.producer", cfg)
	}

	return cfg
}

// ProducerParams contains all dependencies needed to manage the Kafka producer lifecycle.
type ProducerParams struct {
	fx.In
	Lifecycle fx.Lifecycle
	Producer  *KafkaProducer
}

// RunProducer registers lifecycle hooks for the Kafka producer.
// This ensures graceful shutdown when the application stops.
func RunProducer(p ProducerParams) {
	p.Lifecycle.Append(fx.Hook{
		OnStop: func(ctx context.Context) error {
			return p.Producer.Close()
		},
	})
}
