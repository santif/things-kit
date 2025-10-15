# Kafka Producer Test Application

This is a simple end-to-end test application for the Things-Kit Kafka Producer module.

## What This Test Does

The application demonstrates the Kafka Producer working in a real environment by:

1. **Publishing a single message** - Tests basic publish functionality
2. **Publishing a batch of messages** - Tests batch publishing for efficiency
3. **Using proper configuration** - Demonstrates Viper config integration
4. **Graceful shutdown** - Shows proper lifecycle management

## Prerequisites

- Docker and Docker Compose installed
- Go 1.24+ installed

## Quick Start

### Option 1: Using Makefile (Recommended)

The easiest way to run the test is using the provided Makefile:

```bash
# 1. Start Kafka (includes topic creation)
make start

# 2. Run the test application
make run

# 3. Verify messages were published
make verify
```

To see all available commands:
```bash
make help
```

### Option 2: Full Automated Test

Run the complete test cycle automatically:

```bash
make test
make verify
```

### Cleanup

When you're done:
```bash
make clean  # Stops Kafka and removes volumes
```

## Makefile Commands Reference

| Command | Description |
|---------|-------------|
| `make help` | Show all available commands |
| `make start` | Start Kafka and create topic |
| `make run` | Run the test application |
| `make verify` | Consume and display published messages |
| `make test` | Full test cycle (start + run) |
| `make status` | Check if Kafka is running |
| `make topics` | List all Kafka topics |
| `make logs` | Show Kafka logs |
| `make stop` | Stop Kafka |
| `make clean` | Stop Kafka and remove volumes |
| `make tidy` | Run go mod tidy |

## Expected Output

When you run `make run`, you should see:

```
[INFO] === Starting Kafka Producer Test ===
[INFO] Test 1: Publishing single message...
[INFO] ✓ Single message published successfully
[INFO] Test 2: Publishing batch of messages...
[INFO] ✓ Batch messages published successfully
[INFO] === All tests completed successfully ===
```

When you run `make verify`, you should see 6 JSON messages (1 from single test + 5 from batch test):

```json
{"id":"order-001","product":"Laptop","quantity":1,"price":999.99,"timestamp":"..."}
{"id":"order-002","product":"Mouse","quantity":2,"price":25.50,"timestamp":"..."}
{"id":"order-003","product":"Keyboard","quantity":1,"price":75.00,"timestamp":"..."}
...
```

Press `Ctrl+C` to stop the consumer.

## Manual Commands (Without Makefile)

If you prefer not to use the Makefile:

### 1. Start Kafka

```bash
docker compose up -d
```

Wait a few seconds for Kafka to be ready. You can check the logs:

```bash
docker compose logs -f kafka
```

### 2. Run the Test Application

```bash
go mod tidy
go run main.go
```

### 3. Verify Messages

```bash
docker exec -it kafka-test kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders.created \
  --from-beginning
```

### 4. Cleanup

```bash
docker compose down -v
```

## What's Being Tested

### Producer Configuration
- **Brokers**: localhost:9092
- **Compression**: snappy
- **Acknowledgments**: -1 (wait for all replicas)
- **Batch size**: 10 messages
- **Auto topic creation**: enabled

### Functionality Verified
- ✅ Producer initialization
- ✅ Single message publishing
- ✅ Batch message publishing
- ✅ JSON serialization
- ✅ Topic creation
- ✅ Message keys for partitioning
- ✅ Graceful shutdown

## Troubleshooting

### Kafka Won't Start

```bash
# Check Kafka status
make status

# Check if port 9092 is already in use
lsof -i :9092

# If something is using it, stop that service or change the port in docker-compose.yml
```

### Connection Refused Error

```
Error: dial tcp: connect: connection refused
```

**Solution**: Kafka might not be ready yet. Check the status:
```bash
make status
```

If it's starting, wait 10-15 seconds and try again. You can monitor the logs:
```bash
make logs
```

### Messages Not Appearing

1. Check Kafka status and logs:
   ```bash
   make status
   make logs
   ```

2. Verify topic was created:
   ```bash
   make topics
   ```

3. Try consuming messages again:
   ```bash
   make verify
   ```

## Next Steps

Once this basic test works, you can:

1. **Modify the test** - Edit `main.go` to test different scenarios
2. **Change configuration** - Edit `config.yaml` to test different settings
3. **Add more tests** - Create additional test functions
4. **Test error scenarios** - Stop Kafka mid-test to see error handling

## Configuration Options

Edit `config.yaml` to experiment with different settings:

```yaml
kafka:
  producer:
    compression: "snappy"    # Try: none, gzip, lz4, zstd
    required_acks: -1        # Try: 0 (fast), 1 (medium), -1 (safe)
    batch_size: 10           # Try: 1 (no batching), 100 (more batching)
    batch_timeout: 100ms     # Try: 1ms, 1s
```

## Architecture

This test uses the full Things-Kit framework:

```
main.go
  ├── app.New()                    # Application runner
  ├── viperconfig.Module          # Configuration management
  ├── logging.Module              # Structured logging
  ├── kafkaproducer.ProducerModule # Kafka producer
  └── TestPublisher               # Our test logic
```

The producer is injected via Fx dependency injection, demonstrating the framework's patterns.

## Files

- `Makefile` - Convenient commands for running the test
- `docker-compose.yml` - Kafka setup with KRaft mode
- `main.go` - Test application
- `config.yaml` - Producer configuration
- `go.mod` - Module dependencies
- `README.md` - This file
