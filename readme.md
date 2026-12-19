# Kafka Banking Events Lab

## 1. Overview

This project demonstrates event-driven communication using Kafka, Go, and PostgreSQL.

It focuses on practical Kafka concepts:

- Producing banking events.
- Consuming events using a Kafka consumer group.
- Manually committing Kafka offsets.
- Handling duplicate event delivery.
- Implementing consumer-side idempotency with PostgreSQL.
- Retrying transient database failures.
- Understanding failure scenarios and recovery behavior.

The project uses an in-memory/local development setup and is intended as a learning lab, not a production banking system.

## 2. Technology stack

| Technology | Purpose |
|---|---|
| Go | Producer and consumer implementation |
| Apache Kafka | Event streaming and message storage |
| PostgreSQL | Consumer-side idempotency |
| Docker | Running Kafka and supporting infrastructure |
| kafka-go | Go Kafka client |
| lib/pq | PostgreSQL driver |

## 3. Architecture

```text
             Go Producer
                  |
                  v
          Kafka Broker
                  |
                  v
          banking.events
                  |
                  v
          Kafka Consumer
                  |
                  v
          Process Banking Event
                  |
                  v
             PostgreSQL
                  |
                  v
          processed_events
                  |
                  v
          Commit Kafka Offset
```

The consumer commits the Kafka offset only after successful event handling.

If processing fails, the consumer does not commit that message. Kafka can deliver it again when the consumer resumes.

PostgreSQL helps the consumer recognize events that were already processed.

## 4. Project structure

The relevant project files include:

```text
kafka-lab/
├── cmd/
├── internal/
├── docs/
│   ├── architecture.md
│   ├── consumer-idempotency.md
│   ├── retry-mechanism.md
│   └── producer.md
└── README.md
```

The exact source directories may contain additional packages for the producer, consumer, database, and event models.

## 5. Prerequisites

Install or configure:

- Go
- Docker
- Docker Compose, if using a Compose file
- PostgreSQL
- Git

The lab uses these local Kafka settings:

```text
Broker: localhost:9092
Topic: banking.events
Consumer group: banking-consumer-group
```

## 6. Start Kafka

Start the Kafka broker using the Docker configuration in your repository.

If your project has a `docker-compose.yml` file, run:

```bash
docker compose up -d
```

Check that the broker container is running:

```bash
docker ps
```

The local broker container used in this lab is:

```text
kafka-lab-broker
```

If you use a different Docker setup, use its corresponding startup command.

## 7. Create the Kafka topic

If the topic has not already been created, run:

```bash
docker exec kafka-lab-broker \
  /opt/kafka/bin/kafka-topics.sh \
  --create \
  --topic banking.events \
  --bootstrap-server localhost:9092
```

List topics:

```bash
docker exec kafka-lab-broker \
  /opt/kafka/bin/kafka-topics.sh \
  --list \
  --bootstrap-server localhost:9092
```

Describe the topic:

```bash
docker exec kafka-lab-broker \
  /opt/kafka/bin/kafka-topics.sh \
  --describe \
  --topic banking.events \
  --bootstrap-server localhost:9092
```

If the topic already exists, you do not need to create it again.

## 8. Configure PostgreSQL

Make sure PostgreSQL is running and that the application has a valid database connection.

Configure the connection using the method already used by your application, such as its environment variables or configuration file.

Create the consumer idempotency table:

```sql
CREATE TABLE IF NOT EXISTS processed_events (
    event_id TEXT PRIMARY KEY
);
```

The consumer uses this table to identify events that have already been processed.

For an event ID that has already been inserted, the following statement does not insert another row:

```sql
INSERT INTO processed_events (event_id)
VALUES ($1)
ON CONFLICT (event_id) DO NOTHING;
```

## 9. Run the application

From the project root:

```bash
go mod tidy
go run .
```

If your application has a different entry point, use its actual package path. For example:

```bash
go run ./cmd/consumer
```

Run the producer using the entry point defined in your project.

The producer should publish banking events to:

```text
banking.events
```

**Note:** Replace the example entry-point commands above with the actual paths in your repository if your project uses separate producer and consumer commands.

## 10. Verify Kafka messages

You can inspect messages in the topic using:

```bash
docker exec -it kafka-lab-broker \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic banking.events \
  --from-beginning
```

This is useful for checking whether events are reaching Kafka.

Stop the console consumer with `Ctrl+C`.

## 11. Verify PostgreSQL records

Check which event IDs have been processed:

```sql
SELECT event_id
FROM processed_events
ORDER BY event_id;
```

You can compare the event IDs in PostgreSQL with the events published to Kafka.

## 12. Failure scenarios tested

### Scenario 1: Duplicate event delivery

The same event is delivered again.

The consumer attempts to insert its event ID into `processed_events`.

If the ID already exists, PostgreSQL does not insert another row. The consumer identifies the event as a duplicate.

### Scenario 2: PostgreSQL unavailable

The consumer receives an event, but PostgreSQL is unavailable.

The current retry implementation makes a bounded number of attempts with backoff.

If all attempts fail, processing returns an error and the offset is not committed.

The current lab requires the consumer to be restarted after the database is restored.

This demonstrates Kafka redelivery and recovery, but it is not a complete production recovery strategy.

### Scenario 3: Database processing succeeds but Kafka offset commit fails

The database operation succeeds, but the consumer fails before committing the Kafka offset.

When the consumer resumes, Kafka can deliver the same event again.

The consumer detects the existing event ID in PostgreSQL and avoids inserting it again.

### Scenario 4: Invalid event

An event that cannot be decoded or processed should not be treated as successfully processed.

A production system also needs an explicit strategy for permanently invalid events, such as a durable dead-letter queue or operational remediation process.

## 13. Documentation

More detailed explanations are available in the `docs/` directory:

| Document | Description |
|---|---|
| `architecture.md` | Overall architecture and design decisions |
| `consumer-idempotency.md` | Duplicate event handling and database idempotency |
| `retry-mechanism.md` | Retry policy, backoff, and error classification |
| `producer.md` | Producer publishing flow and delivery considerations |

## 14. Important design concepts

This lab demonstrates **at-least-once delivery with idempotent consumer processing**.

It does not provide end-to-end exactly-once processing.

Important distinctions:

- Kafka offset commits track consumer progress.
- PostgreSQL idempotency protects against duplicate event processing.
- Producer idempotence and consumer idempotency solve different problems.
- The Transactional Outbox pattern addresses the database-and-Kafka dual-write problem.
- A Dead Letter Queue is one possible strategy for permanently failing messages; it is not the same as retrying a transient database outage.

## 15. Production considerations

The current implementation demonstrates core Kafka producer and consumer
concepts. Additional work is required before using a similar design in
production.

- **Producer durability:** `RequireAll` should be combined with appropriate
  Kafka replication and minimum in-sync replica configuration.
- **Producer idempotence:** Verify and configure producer idempotence where
  supported by the Kafka client version.
- **Partition ordering:** The current producer uses `EventID` as its key
  with `LeastBytes`. Account-level ordering would require an appropriate
  account-based key and partitioning strategy.
- **Database and Kafka consistency:** Use the Transactional Outbox pattern
  when business database updates and event publishing must be coordinated.
- **Retry handling:** Define bounded retries, backoff, timeouts, and
  handling for publishing failures.
- **Observability:** Monitor publishing failures, latency, consumer lag,
  processing failures, and retry counts.
- **Graceful shutdown:** Stop new publishing operations and close the Kafka
  writer after active operations finish.


## Documentation

| Document | Description |
|---|---|
| [architecture.md](docs/architecture.md) | Overall architecture and design decisions |
| [producer.md](docs/producer.md) | Producer configuration, publishing flow, and delivery considerations |
| [consumer-idempotency.md](docs/consumer-idempotency.md) | Duplicate event handling and database idempotency |
| [retry-mechanism.md](docs/retry-mechanism.md) | Retry policy, backoff, and error classification |