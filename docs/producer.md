# Kafka Producer

## 1. Purpose

The producer publishes banking events to the Kafka topic configured through application configuration.

It is responsible for:

- Serializing banking events.
- Creating Kafka messages.
- Assigning message keys.
- Publishing messages to Kafka.
- Handling publishing errors.
- Closing the Kafka writer.

The project uses the Go Kafka client:

```go
github.com/segmentio/kafka-go
```

## 2. Current implementation

### Producer structure

```go
type KafkaProducer struct {
    writer *kafka.Writer
}
```

The producer wraps `kafka.Writer` rather than exposing the writer directly to the rest of the application.

This keeps Kafka-specific publishing details inside the producer package.

### Producer initialization

```go
func NewKafkaProducer(cfg *config.Config) (*KafkaProducer, error) {
    if cfg == nil {
        return nil, fmt.Errorf("Kafka config is nil")
    }

    writer := &kafka.Writer{
        Addr:         kafka.TCP(cfg.KafkaBroker),
        Topic:        cfg.KafkaTopic,
        Balancer:     &kafka.LeastBytes{},
        MaxAttempts: 5,
        RequiredAcks: kafka.RequireAll,
    }

    return &KafkaProducer{writer: writer}, nil
}
```

The producer reads the broker address and topic from application configuration.

This avoids hardcoding infrastructure settings inside the producer.

### Publishing an event

```go
func (p *KafkaProducer) Publish(
    ctx context.Context,
    event events.BankingEvent,
) error {
    payload, err := json.Marshal(event)
    if err != nil {
        return fmt.Errorf("marshal event: %w", err)
    }

    msg := kafka.Message{
        Key:   []byte(event.EventID),
        Value: payload,
    }

    if err := p.writer.WriteMessages(ctx, msg); err != nil {
        return fmt.Errorf("publish event to Kafka: %w", err)
    }

    return nil
}
```

The method performs three important operations:

1. Serializes the event into JSON.
2. Uses the event ID as the Kafka message key.
3. Publishes the message using `WriteMessages`.

Errors are wrapped with context so the caller can identify whether serialization or publishing failed.

## 3. Why these Kafka settings?

### 3.1 RequiredAcks: kafka.RequireAll

```go
RequiredAcks: kafka.RequireAll,
```

This requests acknowledgement from all in-sync replicas.

The intention is to improve durability by not treating a write as successful after only a leader acknowledgement.

However, this setting must be considered together with Kafka topic and broker configuration.

For example, a replicated topic should have appropriate settings for:

- Replication factor.
- `min.insync.replicas`.
- Unclean leader election policy.

If the required acknowledgements cannot be satisfied, the producer should receive a publishing error rather than silently treating the write as successful.

**Important:** `RequireAll` does not mean every broker in the cluster acknowledges the message. It refers to the in-sync replicas for that partition.

A local single-broker setup cannot demonstrate multi-replica durability.

### 3.2 MaxAttempts: 5

```go
MaxAttempts: 5,
```

The writer is configured with a bounded number of attempts.

This avoids retrying indefinitely inside a single publishing operation.

Retries are useful for transient failures such as temporary network or broker problems.

However, a retry does not guarantee that the previous attempt failed to reach Kafka.

For example:

1. The broker receives the message.
2. The broker writes the message.
3. The acknowledgement is lost because of a network problem.
4. The producer retries.
5. The same logical event may be written again.

This is why consumer-side idempotency is still necessary.

### 3.3 Balancer: LeastBytes

```go
Balancer: &kafka.LeastBytes{},
```

This selects a partition based on the least bytes currently written according to the balancer's strategy.

The purpose is to distribute writes rather than always selecting the same partition.

However, this is not necessarily appropriate when ordering by account is required.

For example, consider:

```text
account-101:
    deposit-1
    withdrawal-2
    deposit-3
```

If these events must be processed in order, they should use the account ID as their Kafka key and a key-based partitioning strategy.

For example:

```go
msg := kafka.Message{
    Key:   []byte(event.AccountID),
    Value: payload,
}
```

With a stable partitioning strategy and unchanged partition count, events for the same account will be assigned to the same partition.

Kafka preserves order within a partition, not across different partitions.

**Current lab choice:** The producer uses `EventID` as its key and `LeastBytes` as its balancer. It does not currently guarantee account-level ordering.

### 3.4 Context support

```go
p.writer.WriteMessages(ctx, msg)
```

The context allows the caller to control the lifetime of the publishing operation.

For example, the caller can provide a deadline:

```go
ctx, cancel := context.WithTimeout(
    context.Background(),
    5*time.Second,
)
defer cancel()

err := producer.Publish(ctx, event)
```

This prevents the caller from waiting indefinitely.

The actual operation's timeout behavior also depends on the Kafka client configuration and context handling.

## 4. Message key and event ID

The current producer uses:

```go
Key: []byte(event.EventID),
```

An event ID identifies a logical event.

For example:

```json
{
  "event_id": "deposit-1",
  "type": "DEPOSIT",
  "account_id": "account-101",
  "amount_cents": 50000
}
```

Using the event ID as a key is useful for identifying the event and retaining a stable message key across retries.

However, event identity and partitioning requirements are different concerns.

| Key | Purpose |
|---|---|
| Event ID | Identifies a logical event |
| Account ID | Groups events for an account into the same partition |

Choose the key based on the ordering requirement of the business workflow.

## 5. Error handling

The producer returns an error when serialization or Kafka publishing fails.

The caller is responsible for handling the error.

For example:

```go
if err := producer.Publish(ctx, event); err != nil {
    // Log the error and apply the application's failure policy.
}
```

A publishing error does not always prove that Kafka did not store the message.

The broker might have accepted the message while the acknowledgement was lost.

Therefore, blindly generating a new event ID and publishing again can create a second logical event.

The application should retain the original event ID when retrying the same logical event.

## 6. Producer shutdown

The producer exposes:

```go
func (p *KafkaProducer) Close() error {
    return p.writer.Close()
}
```

The application should close the writer during graceful shutdown.

A typical lifecycle is:

1. Stop accepting new operations that publish events.
2. Allow active publishing operations to finish or reach their deadlines.
3. Close the Kafka writer.
4. Close other application resources.

The writer should not be closed while active publishing operations are still expected to use it.

## 7. Production considerations

The current producer contains useful reliability settings, but additional configuration and application-level behavior should be considered before production use.

### 7.1 Idempotent publishing

Producer retries can create duplicate records when the result of a previous write is uncertain.

Kafka producer idempotence can help prevent duplicates caused by supported producer retries.

Do not assume it is enabled simply because `RequiredAcks` is set to `RequireAll`.

Verify support and configuration for the exact `kafka-go` version being used.

Consumer-side idempotency should remain in place because events can also be redelivered after consumer failures.

### 7.2 Account-level ordering

If banking operations must be processed in order for each account, use the account ID as the message key.

For example:

```go
Key: []byte(event.AccountID),
```

Use a compatible key-based partitioning strategy.

Remember that increasing the topic partition count can change key-to-partition mapping. Ordering across a partition-count change requires additional consideration.

### 7.3 Transactional Outbox

A producer can successfully publish to Kafka, but the application may have already committed a database transaction before publishing.

Consider this sequence:

1. Update account information in PostgreSQL.
2. Commit the database transaction.
3. Publish the corresponding event to Kafka.
4. Kafka publishing fails.

Now the database update exists, but the event is missing.

This is the dual-write problem.

A common production solution is the Transactional Outbox pattern.

The application writes both business data and an outbox event in the same PostgreSQL transaction.

A separate publisher reads pending outbox records and publishes them to Kafka.

```text
Application
    |
    v
PostgreSQL Transaction
    |
    +---- Business Data
    |
    +---- Outbox Event
    |
    v
Commit
    |
    v
Outbox Publisher
    |
    v
Kafka
```

The publisher must also handle duplicate publication. Consumers should remain idempotent.

The current producer implementation does not demonstrate a transactional outbox.

### 7.4 Observability

Production systems should monitor:

- Publishing success and failure counts.
- Publishing latency.
- Retry counts.
- Broker connectivity errors.
- Timeout errors.
- Events that repeatedly fail to publish.

Logs should include the event ID and relevant request or correlation ID without exposing sensitive banking information.

### 7.5 Kafka infrastructure

Producer durability depends on the Kafka cluster as well as the producer configuration.

For production, review:

- Replication factor.
- Minimum in-sync replicas.
- Broker availability.
- Topic retention.
- Unclean leader election settings.
- Monitoring and alerting.

## 8. Current implementation vs production considerations

| Area | Current implementation | Production consideration |
|---|---|---|
| Broker | Configurable broker address | Highly available Kafka cluster |
| Topic | Configurable topic | Replication and retention strategy |
| Balancer | LeastBytes | Key-based partitioning if ordering is required |
| Message key | Event ID | Account ID if account-level ordering is required |
| Acknowledgements | RequireAll | Align with replication and minimum ISR |
| Attempts | MaxAttempts: 5 | Review retry limits, backoff, and failure policy |
| Context | Caller-provided context | Bounded deadlines and cancellation |
| Idempotence | Not explicitly configured | Verify and configure producer idempotence where supported |
| Database + Kafka | No outbox shown | Transactional Outbox when required |
| Shutdown | Writer Close method | Coordinated graceful shutdown |

## 9. Key takeaway

The producer is responsible for publishing a banking event to Kafka.

`RequireAll` improves acknowledgement durability, bounded attempts limit retries, and the event ID provides a stable event identity.

However, producer reliability is not achieved through one setting.

It depends on producer configuration, Kafka replication, partitioning strategy, application retry behavior, and coordination with database transactions.

Consumer-side idempotency remains necessary because duplicate event delivery is possible.