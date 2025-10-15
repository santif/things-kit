# module/kafkaproducer - Kafka Producer Implementation

This module provides a Kafka-based implementation of the `module/messaging` Producer interface for Things-Kit.

## Overview

The `module/kafkaproducer` package implements the `messaging.Producer` interface using [segmentio/kafka-go](https://github.com/segmentio/kafka-go). It's the default message publishing implementation for Things-Kit applications.

## Features

- ✅ Implements `messaging.Producer` interface
- ✅ Single message and batch publishing
- ✅ Configurable compression (gzip, snappy, lz4, zstd)
- ✅ Configurable acknowledgment levels
- ✅ Automatic retries with exponential backoff
- ✅ Lifecycle management via Fx
- ✅ Configuration through Viper (YAML + environment variables)
- ✅ Graceful shutdown with message flushing

## Installation

```bash
go get github.com/things-kit/module/kafkaproducer
```

## Basic Usage

### 1. Add Module to Application

```go
package main

import (
    "context"
    "encoding/json"
    "github.com/things-kit/app"
    "github.com/things-kit/module/kafkaproducer"
    "github.com/things-kit/module/messaging"
    "github.com/things-kit/module/viperconfig"
    "github.com/things-kit/module/logging"
    "go.uber.org/fx"
)

func main() {
    app.New(
        viperconfig.Module,
        logging.Module,
        kafkaproducer.ProducerModule,

        // Provide your service
        fx.Provide(NewOrderService),

        // Register producer lifecycle
        fx.Invoke(kafkaproducer.RunProducer),
    ).Run()
}
```

### 2. Use Producer in Your Service

```go
type OrderService struct {
    producer messaging.Producer
    logger   log.Logger
}

func NewOrderService(producer messaging.Producer, logger log.Logger) *OrderService {
    return &OrderService{
        producer: producer,
        logger:   logger,
    }
}

func (s *OrderService) CreateOrder(ctx context.Context, order Order) error {
    // Save order to database...

    // Publish event
    eventData, err := json.Marshal(order)
    if err != nil {
        return err
    }

    err = s.producer.Publish(ctx, "orders.created", []byte(order.ID), eventData)
    if err != nil {
        s.logger.ErrorC(ctx, "Failed to publish order event", err)
        return err
    }

    s.logger.InfoC(ctx, "Order created and event published",
        log.Field{Key: "order_id", Value: order.ID},
    )

    return nil
}
```

### 3. Configure

Create `config.yaml`:

```yaml
kafka:
  producer:
    brokers:
      - "localhost:9092"
    compression: "snappy"
    required_acks: -1  # Wait for all in-sync replicas
    batch_size: 100
    batch_timeout: 1s
```

That's it! Your application can now publish messages to Kafka.

## Configuration

### Complete Configuration Options

```yaml
kafka:
  producer:
    # Kafka broker addresses (required)
    brokers:
      - "kafka-1:9092"
      - "kafka-2:9092"
      - "kafka-3:9092"

    # Maximum number of publish attempts (default: 3)
    max_attempts: 3

    # Batch size for efficient publishing (default: 100)
    batch_size: 100

    # Maximum time to wait before sending a batch (default: 1s)
    batch_timeout: 1s

    # Compression codec: none, gzip, snappy, lz4, zstd (default: snappy)
    compression: "snappy"

    # Acknowledgment level (default: -1)
    # -1: Wait for all in-sync replicas (most durable)
    #  0: Don't wait for acknowledgment (fastest, least durable)
    #  1: Wait for leader acknowledgment only
    required_acks: -1

    # Timeout for write operations (default: 10s)
    write_timeout: 10s

    # Timeout for read operations (default: 10s)
    read_timeout: 10s

    # Allow automatic topic creation (default: false)
    allow_auto_topic_creation: false
```

### Environment Variables

Override configuration with environment variables:

```bash
export KAFKA_PRODUCER_BROKERS="kafka-1:9092,kafka-2:9092"
export KAFKA_PRODUCER_COMPRESSION="snappy"
export KAFKA_PRODUCER_REQUIRED_ACKS="-1"
export KAFKA_PRODUCER_BATCH_SIZE="100"
```

## Advanced Usage

### Batch Publishing

For high-throughput scenarios, use batch publishing:

```go
type EventPublisher struct {
    producer messaging.Producer
}

func (p *EventPublisher) PublishOrderEvents(ctx context.Context, orders []Order) error {
    messages := make([]messaging.Message, len(orders))

    for i, order := range orders {
        data, err := json.Marshal(order)
        if err != nil {
            return err
        }

        messages[i] = messaging.Message{
            Key:   []byte(order.ID),
            Value: data,
        }
    }

    return p.producer.PublishBatch(ctx, "orders.created", messages)
}
```

### Publishing with Headers and Metadata

```go
type Event struct {
    Type      string    `json:"type"`
    Timestamp time.Time `json:"timestamp"`
    Data      any       `json:"data"`
}

func (s *Service) PublishEvent(ctx context.Context, eventType string, data any) error {
    event := Event{
        Type:      eventType,
        Timestamp: time.Now(),
        Data:      data,
    }

    eventJSON, err := json.Marshal(event)
    if err != nil {
        return err
    }

    // Use event type as key for partitioning
    key := []byte(eventType)

    return s.producer.Publish(ctx, "events", key, eventJSON)
}
```

### Error Handling and Retry

The producer automatically retries on transient failures. For custom error handling:

```go
func (s *Service) PublishWithRetry(ctx context.Context, topic string, key, value []byte) error {
    err := s.producer.Publish(ctx, topic, key, value)
    if err != nil {
        // Log error and potentially send to DLQ
        s.logger.ErrorC(ctx, "Failed to publish after retries", err,
            log.Field{Key: "topic", Value: topic},
        )

        // Send to dead letter queue
        dlqTopic := topic + ".dlq"
        _ = s.producer.Publish(ctx, dlqTopic, key, value)

        return err
    }

    return nil
}
```

### Publishing Patterns

#### Event Sourcing

```go
type OrderEventStore struct {
    producer messaging.Producer
}

func (es *OrderEventStore) AppendEvent(ctx context.Context, aggregateID string, event OrderEvent) error {
    eventData, err := json.Marshal(event)
    if err != nil {
        return err
    }

    // Use aggregate ID as partition key for ordering
    key := []byte(aggregateID)

    return es.producer.Publish(ctx, "order-events", key, eventData)
}
```

#### Change Data Capture (CDC)

```go
type ChangePublisher struct {
    producer messaging.Producer
}

func (cp *ChangePublisher) PublishChange(ctx context.Context, table string, operation string, record any) error {
    change := map[string]any{
        "table":     table,
        "operation": operation,
        "data":      record,
        "timestamp": time.Now(),
    }

    data, err := json.Marshal(change)
    if err != nil {
        return err
    }

    topic := fmt.Sprintf("cdc.%s", table)
    return cp.producer.Publish(ctx, topic, []byte(operation), data)
}
```

#### Transactional Outbox Pattern

```go
type OutboxProcessor struct {
    db       *sql.DB
    producer messaging.Producer
}

func (op *OutboxProcessor) ProcessOutbox(ctx context.Context) error {
    // Read from outbox table
    rows, err := op.db.QueryContext(ctx, "SELECT id, topic, key, value FROM outbox WHERE published = false LIMIT 100")
    if err != nil {
        return err
    }
    defer rows.Close()

    var messages []messaging.Message
    var ids []int64

    for rows.Next() {
        var id int64
        var topic, key, value string

        if err := rows.Scan(&id, &topic, &key, &value); err != nil {
            return err
        }

        messages = append(messages, messaging.Message{
            Key:   []byte(key),
            Value: []byte(value),
        })
        ids = append(ids, id)
    }

    // Publish batch
    if len(messages) > 0 {
        if err := op.producer.PublishBatch(ctx, "events", messages); err != nil {
            return err
        }

        // Mark as published
        for _, id := range ids {
            _, err := op.db.ExecContext(ctx, "UPDATE outbox SET published = true WHERE id = ?", id)
            if err != nil {
                return err
            }
        }
    }

    return nil
}
```

## Compression

Choose the appropriate compression codec based on your needs:

| Codec  | Compression Ratio | CPU Usage | Speed     | Use Case                          |
|--------|------------------|-----------|-----------|-----------------------------------|
| none   | 1x               | None      | Fastest   | Low latency, small messages       |
| snappy | 2-3x             | Low       | Fast      | **Recommended default**           |
| lz4    | 2-3x             | Low       | Fast      | Similar to snappy                 |
| gzip   | 3-5x             | High      | Slower    | Network bandwidth constrained     |
| zstd   | 3-4x             | Medium    | Medium    | Good balance, newer               |

```yaml
kafka:
  producer:
    compression: "snappy"  # Recommended for most use cases
```

## Acknowledgment Levels

Choose based on your durability vs. throughput requirements:

| Level | Behavior                              | Durability | Latency | Use Case                    |
|-------|---------------------------------------|------------|---------|------------------------------|
| -1    | Wait for all in-sync replicas        | Highest    | Highest | Critical data, transactions  |
| 1     | Wait for leader only                 | Medium     | Medium  | Standard events              |
| 0     | Fire and forget, no wait             | Lowest     | Lowest  | Metrics, logs, high volume   |

```yaml
kafka:
  producer:
    required_acks: -1  # Recommended for critical data
```

## Performance Tips

1. **Use Batching**: Publish multiple messages together for better throughput
2. **Choose Compression Wisely**: Snappy offers good balance for most cases
3. **Tune Batch Size**: Larger batches = better throughput, but higher latency
4. **Partition Keys**: Use consistent keys for ordering guarantees
5. **Async Patterns**: Don't block request handlers on Kafka publish

```go
// Good: Async publishing pattern
func (s *Service) CreateOrder(ctx context.Context, order Order) error {
    // Save to database first
    if err := s.db.SaveOrder(ctx, order); err != nil {
        return err
    }

    // Publish async (fire and forget)
    go func() {
        ctx := context.Background()
        data, _ := json.Marshal(order)
        _ = s.producer.Publish(ctx, "orders.created", []byte(order.ID), data)
    }()

    return nil
}
```

## Lifecycle

The Kafka producer integrates with Fx lifecycle:

- **OnStop**:
  - Flushes any pending messages
  - Waits for in-flight publishes to complete
  - Closes Kafka connection

No manual lifecycle management needed! Use `kafkaproducer.RunProducer` to register hooks.

## Testing

### Mock Producer

```go
import "github.com/stretchr/testify/mock"

type MockProducer struct {
    mock.Mock
}

func (m *MockProducer) Publish(ctx context.Context, topic string, key, value []byte) error {
    args := m.Called(ctx, topic, key, value)
    return args.Error(0)
}

func (m *MockProducer) PublishBatch(ctx context.Context, topic string, messages []messaging.Message) error {
    args := m.Called(ctx, topic, messages)
    return args.Error(0)
}

func (m *MockProducer) Close() error {
    args := m.Called()
    return args.Error(0)
}

// Test
func TestOrderService_CreateOrder(t *testing.T) {
    mockProducer := new(MockProducer)
    mockProducer.On("Publish", mock.Anything, "orders.created", mock.Anything, mock.Anything).Return(nil)

    service := NewOrderService(mockProducer, logger)
    err := service.CreateOrder(context.Background(), order)

    assert.NoError(t, err)
    mockProducer.AssertExpectations(t)
}
```

### Integration Tests

Use [testcontainers-go](https://github.com/testcontainers/testcontainers-go):

```go
func TestKafkaProducer_Integration(t *testing.T) {
    ctx := context.Background()

    // Start Kafka container
    kafkaContainer, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
        ContainerRequest: testcontainers.ContainerRequest{
            Image:        "confluentinc/cp-kafka:7.5.0",
            ExposedPorts: []string{"9093/tcp"},
            Env: map[string]string{
                "KAFKA_LISTENERS": "PLAINTEXT://0.0.0.0:9093",
            },
        },
        Started: true,
    })
    require.NoError(t, err)
    defer kafkaContainer.Terminate(ctx)

    broker, _ := kafkaContainer.Host(ctx)
    port, _ := kafkaContainer.MappedPort(ctx, "9093")
    brokerAddr := fmt.Sprintf("%s:%s", broker, port.Port())

    // Configure producer
    viper.Set("kafka.producer.brokers", []string{brokerAddr})

    cfg := kafkaproducer.NewConfig(viper.GetViper())
    producer, err := kafkaproducer.NewKafkaProducer(cfg, logger)
    require.NoError(t, err)
    defer producer.Close()

    // Test publishing
    err = producer.Publish(ctx, "test-topic", []byte("key1"), []byte("value1"))
    assert.NoError(t, err)
}
```

## Troubleshooting

### Connection Refused

```
Error: dial tcp: connect: connection refused
```

**Solution**: Ensure Kafka is running:
```bash
docker-compose up kafka
```

### Message Too Large

```
Error: message too large
```

**Solution**: Increase broker's `message.max.bytes` or reduce message size:
```yaml
kafka:
  producer:
    batch_size: 50  # Reduce batch size
```

### Timeout Errors

```
Error: context deadline exceeded
```

**Solution**: Increase timeouts or check network connectivity:
```yaml
kafka:
  producer:
    write_timeout: 30s
    read_timeout: 30s
```

### Slow Publishing

**Symptoms**: High latency, low throughput

**Solutions**:
1. Enable batching: Increase `batch_size` and `batch_timeout`
2. Use appropriate compression
3. Consider using `required_acks: 1` for non-critical data
4. Scale Kafka brokers and partitions

## Comparison with Consumer

| Module           | Purpose          | Interface             |
|------------------|------------------|-----------------------|
| kafka            | Consume messages | `messaging.Consumer`  |
| kafkaproducer    | Publish messages | `messaging.Producer`  |

Both can be used together in the same application:

```go
app.New(
    viperconfig.Module,
    logging.Module,
    kafka.Module,              // For consuming
    kafkaproducer.ProducerModule, // For producing
    fx.Provide(NewOrderProcessor),
    fx.Invoke(kafka.RunConsumer),
    fx.Invoke(kafkaproducer.RunProducer),
).Run()
```

## Alternatives

Want to use a different message broker? Create your own implementation:

- **RabbitMQ**: Create `module/rabbitmqproducer` implementing `messaging.Producer`
- **AWS SNS/SQS**: Cloud-native pub/sub and queuing
- **Google Pub/Sub**: GCP messaging service
- **NATS**: Lightweight, high-performance messaging

See [module/messaging README](../messaging/README.md) for guidance on creating custom implementations.

## Dependencies

- `github.com/segmentio/kafka-go` - Kafka client
- `github.com/things-kit/module/messaging` - Messaging interfaces
- `github.com/things-kit/module/log` - Logging interface
- `github.com/spf13/viper` - Configuration
- `go.uber.org/fx` - Dependency injection

## Best Practices

1. **Use Partition Keys**: For ordered processing, use consistent keys
2. **Handle Errors**: Implement proper error handling and retry logic
3. **Monitor Publishing**: Track latency, throughput, and error rates
4. **Schema Evolution**: Use versioned schemas (Avro, Protobuf)
5. **Idempotent Producers**: Enable idempotence for exactly-once semantics
6. **Batching**: Use batch publishing for high-throughput scenarios
7. **Compression**: Enable compression to reduce network usage

## License

MIT License - see LICENSE file for details
