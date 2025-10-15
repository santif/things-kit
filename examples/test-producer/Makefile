.PHONY: help start stop run verify clean logs status tidy test topics

# Default target
help:
	@echo "Kafka Producer Test - Available commands:"
	@echo ""
	@echo "  make start    - Start Kafka and create topic"
	@echo "  make run      - Run the test application"
	@echo "  make verify   - Consume and display published messages"
	@echo "  make topics   - List all Kafka topics"
	@echo "  make logs     - Show Kafka logs"
	@echo "  make status   - Check if Kafka is running"
	@echo "  make stop     - Stop Kafka"
	@echo "  make clean    - Stop Kafka and remove volumes"
	@echo "  make tidy     - Run go mod tidy"
	@echo "  make test     - Full test cycle (start + run)"
	@echo ""
	@echo "Quick start:"
	@echo "  1. make start"
	@echo "  2. make run"
	@echo "  3. make verify"

# Start Kafka
start:
	@echo "Starting Kafka..."
	docker compose up -d
	@echo "Waiting for Kafka to be ready..."
	@sleep 15
	@echo "Creating orders.created topic..."
	@docker exec kafka-test /opt/kafka/bin/kafka-topics.sh \
		--bootstrap-server localhost:9092 \
		--create \
		--topic orders.created \
		--partitions 3 \
		--replication-factor 1 \
		--if-not-exists 2>/dev/null || true
	@echo "✓ Kafka is ready on localhost:9092"

# Stop Kafka
stop:
	@echo "Stopping Kafka..."
	docker compose down

# Clean everything (stop and remove volumes)
clean:
	@echo "Cleaning up Kafka and volumes..."
	docker compose down -v
	@echo "✓ Cleanup complete"

# Run the test application
run: tidy
	@echo "Running test application..."
	@echo ""
	go run main.go

# Verify messages were published
verify:
	@echo "Consuming messages from orders.created topic..."
	@echo "Press Ctrl+C to stop"
	@echo ""
	docker exec -it kafka-test /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server localhost:9092 \
		--topic orders.created \
		--from-beginning

# Show Kafka logs
logs:
	docker compose logs -f kafka

# Check if Kafka is running
status:
	@echo "Checking Kafka status..."
	@docker compose ps
	@echo ""
	@if docker compose ps | grep -q "Up"; then \
		echo "✓ Kafka is running"; \
		docker exec kafka-test /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 2>/dev/null && echo "✓ Kafka is accepting connections" || echo "⚠ Kafka is starting..."; \
	else \
		echo "✗ Kafka is not running. Run 'make start' to start it."; \
	fi

# Run go mod tidy
tidy:
	@go mod tidy

# List topics
topics:
	@echo "Kafka topics:"
	@docker exec kafka-test /opt/kafka/bin/kafka-topics.sh \
		--bootstrap-server localhost:9092 \
		--list

# Full test cycle
test: start
	@echo "Waiting for Kafka to be fully ready..."
	@sleep 5
	@$(MAKE) run
	@echo ""
	@echo "Test completed! To verify messages, run: make verify"
