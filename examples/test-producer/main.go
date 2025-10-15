package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/things-kit/app"
	"github.com/things-kit/module/kafkaproducer"
	"github.com/things-kit/module/log"
	"github.com/things-kit/module/logging"
	"github.com/things-kit/module/messaging"
	"github.com/things-kit/module/viperconfig"
	"go.uber.org/fx"
)

// Order represents a simple order for testing
type Order struct {
	ID        string    `json:"id"`
	Product   string    `json:"product"`
	Quantity  int       `json:"quantity"`
	Price     float64   `json:"price"`
	Timestamp time.Time `json:"timestamp"`
}

// TestPublisher demonstrates using the Kafka producer
type TestPublisher struct {
	producer messaging.Producer
	logger   log.Logger
}

// NewTestPublisher creates a new test publisher
func NewTestPublisher(producer messaging.Producer, logger log.Logger) *TestPublisher {
	return &TestPublisher{
		producer: producer,
		logger:   logger,
	}
}

// Run executes the test publishing scenarios
func (tp *TestPublisher) Run() error {
	ctx := context.Background()

	tp.logger.Info("=== Starting Kafka Producer Test ===")

	// Test 1: Publish a single message
	if err := tp.testSingleMessage(ctx); err != nil {
		return fmt.Errorf("single message test failed: %w", err)
	}

	// Test 2: Publish a batch of messages
	if err := tp.testBatchMessages(ctx); err != nil {
		return fmt.Errorf("batch messages test failed: %w", err)
	}

	tp.logger.Info("=== All tests completed successfully ===")
	tp.logger.Info("To verify messages were published, run:")
	tp.logger.Info("  docker exec -it kafka-test kafka-console-consumer.sh \\")
	tp.logger.Info("    --bootstrap-server localhost:9092 \\")
	tp.logger.Info("    --topic orders.created \\")
	tp.logger.Info("    --from-beginning")

	return nil
}

// testSingleMessage tests publishing a single message
func (tp *TestPublisher) testSingleMessage(ctx context.Context) error {
	tp.logger.Info("Test 1: Publishing single message...")

	order := Order{
		ID:        "order-001",
		Product:   "Laptop",
		Quantity:  1,
		Price:     999.99,
		Timestamp: time.Now(),
	}

	data, err := json.Marshal(order)
	if err != nil {
		return err
	}

	err = tp.producer.Publish(ctx, "orders.created", []byte(order.ID), data)
	if err != nil {
		tp.logger.Error("Failed to publish single message", err)
		return err
	}

	tp.logger.Info("✓ Single message published successfully",
		log.Field{Key: "order_id", Value: order.ID},
		log.Field{Key: "topic", Value: "orders.created"},
	)

	return nil
}

// testBatchMessages tests publishing a batch of messages
func (tp *TestPublisher) testBatchMessages(ctx context.Context) error {
	tp.logger.Info("Test 2: Publishing batch of messages...")

	orders := []Order{
		{ID: "order-002", Product: "Mouse", Quantity: 2, Price: 25.50, Timestamp: time.Now()},
		{ID: "order-003", Product: "Keyboard", Quantity: 1, Price: 75.00, Timestamp: time.Now()},
		{ID: "order-004", Product: "Monitor", Quantity: 1, Price: 299.99, Timestamp: time.Now()},
		{ID: "order-005", Product: "Webcam", Quantity: 1, Price: 89.99, Timestamp: time.Now()},
		{ID: "order-006", Product: "Headset", Quantity: 1, Price: 59.99, Timestamp: time.Now()},
	}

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

	err := tp.producer.PublishBatch(ctx, "orders.created", messages)
	if err != nil {
		tp.logger.Error("Failed to publish batch messages", err)
		return err
	}

	tp.logger.Info("✓ Batch messages published successfully",
		log.Field{Key: "message_count", Value: len(messages)},
		log.Field{Key: "topic", Value: "orders.created"},
	)

	return nil
}

func main() {
	app.New(
		// Core modules
		viperconfig.Module,
		logging.Module,

		// Kafka producer module
		kafkaproducer.ProducerModule,

		// Register our test publisher
		fx.Provide(NewTestPublisher),

		// Run the producer lifecycle
		fx.Invoke(kafkaproducer.RunProducer),

		// Run our tests
		fx.Invoke(func(lc fx.Lifecycle, tp *TestPublisher, logger log.Logger) {
			lc.Append(fx.Hook{
				OnStart: func(ctx context.Context) error {
					// Give Kafka more time to be fully ready
					logger.Info("Waiting for Kafka to be fully ready...")
					time.Sleep(5 * time.Second)
					return tp.Run()
				},
			})
		}),
	).Run()
}
