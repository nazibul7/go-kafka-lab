# Kafka Lab – Architecture and Design Decisions

## 1. Project Overview

This project explores reliable event-driven communication using Apache Kafka, Go, and PostgreSQL.

The application publishes banking events to Kafka. A Go consumer reads those events, processes them, and uses PostgreSQL to track which event IDs have already been processed.

The main focus is understanding:

- Asynchronous communication using Kafka.
- Producer and consumer responsibilities.
- Consumer groups and offset management.
- Manual offset commits.
- Consumer-side idempotency.
- Retry mechanisms for transient failures.
- Message redelivery and failure recovery.

The implementation is intentionally kept simple to understand the underlying distributed-system concepts before introducing more infrastructure.

## 2. High-Level Architecture

```text
                 Go Producer
                      |
                      | Publish BankingEvent
                      v
              Kafka Broker (KRaft)
                      |
                Topic: banking.events
                      |
                      v
             Go Kafka Consumer
                      |
                      | FetchMessage()
                      v
                Decode JSON
                      |
                      v
                Event Handler
                      |
                      v
             Retry Database Operation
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

## 3. Component Responsibilities

### 3.1 Producer

The producer publishes banking events to the Kafka topic.

A small `KafkaProducer` wrapper encapsulates the Kafka writer and exposes a `Publish()` method.

**Why separate the producer from business logic?**

The application should not need to know the low-level Kafka publishing details.

This separation keeps the application-facing API simple and makes the messaging implementation easier to maintain.

### 3.2 Kafka Broker

Kafka acts as the intermediary between the producer and consumer.

The producer does not need to know whether the consumer is running or available when an event is published.

Kafka stores the messages and allows consumers to read them independently.

**Why Kafka instead of direct HTTP communication?**

With direct HTTP communication, the producer may need the downstream service to be available at the time of the request.

Kafka provides asynchronous communication:

- Producer and consumer are decoupled.
- Messages remain available for consumption according to Kafka's retention configuration.
- Consumers can process messages independently.
- Consumers can recover from downtime by reading uncommitted messages.

**Trade-off:** Kafka introduces operational complexity, including brokers, topics, partitions, consumer groups, offsets, and monitoring.

For a simple synchronous application, HTTP may be easier. Kafka becomes useful when asynchronous communication and buffering between services are valuable.

### 3.3 Consumer

The consumer reads messages from Kafka using `kafka.Reader`.

Its responsibilities are:

1. Fetch a message.
2. Deserialize the JSON payload.
3. Invoke the event handler.
4. Commit the Kafka message after successful handling.

The consumer handles Kafka-specific operations, while the handler handles event processing.

**Why separate the consumer and handler?**

This keeps message transport concerns separate from application processing.

For example, the consumer does not need to know the SQL query used to store processed event IDs.

### 3.4 PostgreSQL

PostgreSQL stores processed event IDs in the `processed_events` table.

The table helps identify messages that have already been handled by the consumer.

**Why PostgreSQL instead of an in-memory map?**

An in-memory map loses its contents when the application restarts.

PostgreSQL provides persistent storage and a unique constraint that can enforce event-ID uniqueness even when multiple processing attempts occur.

**Trade-off:** It introduces a database dependency and requires a retention strategy because processed-event records continue accumulating.

## 4. Important Design Decision: Manual Offset Commit

The consumer uses:

- `FetchMessage()`
- `CommitMessages()`

The Kafka message is committed only after the event handler returns successfully.

### Why commit after processing?

Consider this sequence:

```text
Consumer receives event
        |
        v
Database operation
        |
        v
Database succeeds
        |
        v
Commit Kafka offset
```

If the consumer commits before the database operation and then crashes, Kafka may consider the message processed even though the database operation never completed.

Committing after successful handling avoids that particular message-loss scenario.

### Trade-off

There is still a possibility that the database operation succeeds but the Kafka offset commit does not.

In that situation, Kafka may deliver the same message again.

This is why manual commits alone are not enough. The consumer must also handle duplicate delivery safely.

## 5. Important Design Decision: Consumer-Side Idempotency

Kafka provides at-least-once delivery behavior in this design.

That means the same message may be delivered more than once.

The consumer uses a PostgreSQL `processed_events` table and a unique event ID to detect duplicates.

```sql
INSERT INTO processed_events (event_id)
VALUES ($1)
ON CONFLICT (event_id) DO NOTHING;
```

The operation returns whether a new row was inserted.

- One affected row: new event.
- Zero affected rows: duplicate event.

A duplicate is treated as successfully handled, allowing the Kafka message to be committed.

**Why is this important?**

Without idempotency, a message redelivered after a successful database operation could repeat the same database effect.

The unique constraint provides a persistent way to identify previously processed event IDs.

The current implementation demonstrates consumer-side event tracking. If actual business database updates are added, they must be performed in the same PostgreSQL transaction as the processed-event insert.


## 6. Important Design Decision: Bounded Retries

Database operations can fail temporarily because of network issues or database unavailability.

Instead of immediately failing on the first transient error, the consumer's handler uses a retry helper.

Current retry policy:

- Maximum attempts: 3.
- Exponential backoff.
- Observed delays: 1 second, then 2 seconds.
- Context cancellation is respected.
- Only errors classified as retryable are retried.

**Why bounded retries?**

Retrying indefinitely can hold processing resources forever and hide persistent failures.

A bounded retry policy gives temporary failures a chance to recover without allowing an operation to retry forever.

If all attempts fail, the handler returns an error and the consumer exits without committing the message.

After the database is restored, the consumer can be restarted and Kafka can redeliver the message.


## 7. Failure Handling Strategy

The current design handles failures at different boundaries.

| Failure | Current behavior |
|---|---|
| Database temporarily unavailable | Retry database operation |
| All three attempts fail | Handler returns error; consumer exits without committing |
| Consumer restarts | Kafka redelivers uncommitted message |
| Same event is delivered again | PostgreSQL identifies duplicate |
| JSON decoding fails | Consumer returns error; no commit |
| Kafka commit fails | Consumer returns error; message may be redelivered |

The current lab uses manual restart after retry exhaustion. Automatic consumer recovery is not implemented.

## 8. Delivery Guarantee

The current architecture provides:

**At-least-once delivery combined with idempotent consumer-side database handling.**

It does not provide end-to-end exactly-once processing.

Kafka offset commits and PostgreSQL writes are separate operations. There is no distributed transaction coordinating both systems.

Idempotency makes the database operation safe when Kafka redelivers a message, but it does not make arbitrary external side effects exactly once.

## 9. Current Limitations

The following are not yet implemented:

- Automatic consumer restart or reconnection after retry exhaustion.
- Dead Letter Queue for malformed or permanently failing messages.
- Atomic business database updates combined with processed-event tracking.
- Production monitoring and alerting.
- Complete production-grade classification of all transient database and network errors.
- A production retention policy for processed-event records.

These are potential future improvements, not current implementation features.

## 10. Summary

The main design principle of this project is to handle failures without prematurely acknowledging Kafka messages.

The architecture combines:

1. Kafka for asynchronous event delivery.
2. Manual offset commits after successful handling.
3. PostgreSQL for persistent consumer-side idempotency.
4. Bounded retries with exponential backoff for transient database failures.
5. Kafka redelivery when processing fails before the offset is committed.

Together, these mechanisms demonstrate how an event-driven consumer can handle temporary failures and repeated message delivery without creating duplicate processed-event records.