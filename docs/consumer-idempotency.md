# Consumer Idempotency

## 1. What is consumer idempotency?

Consumer idempotency means processing the same Kafka event multiple times should not create duplicate effects.

Kafka can redeliver an event if the consumer processes it but fails before committing its offset.

For example:

1. Consumer receives `deposit-1`.
2. Consumer processes the event and stores its ID in PostgreSQL.
3. Consumer crashes before committing the Kafka offset.
4. Consumer restarts.
5. Kafka delivers `deposit-1` again.

Without idempotency, the consumer could process the same event twice.

## 2. How I implemented it

I created a PostgreSQL table named `processed_events` to track event IDs that have already been processed.

```sql
CREATE TABLE processed_events (
    event_id VARCHAR(255) PRIMARY KEY,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

The `event_id` is the primary key, so PostgreSQL prevents the same event ID from being inserted more than once.

### Insert query

```sql
INSERT INTO processed_events (event_id)
VALUES ($1)
ON CONFLICT (event_id) DO NOTHING;
```

- If the event ID is new, PostgreSQL inserts it.
- If the event ID already exists, PostgreSQL does nothing.
- It does not return a duplicate-key error for an existing ID.

### Checking whether it was a duplicate

I use `RowsAffected()`:

```go
rowsAffected, err := result.RowsAffected()
if err != nil {
    return false, err
}

if rowsAffected == 0 {
    return false, nil // Duplicate event
}

return true, nil // New event
```

The boolean indicates whether the event ID was newly inserted.

## 3. Why use the database for idempotency?

I could maintain a Go map containing processed event IDs, but that would not be reliable across restarts.

For example:

- The consumer processes an event and stores its ID in memory.
- The consumer restarts.
- The in-memory map is lost.
- Kafka redelivers the event.
- The consumer no longer knows it has processed that event.

PostgreSQL provides persistent storage, and the primary key enforces uniqueness even if multiple consumers attempt to insert the same event ID concurrently.

## 4. Important failure scenario: Database succeeds, Kafka commit fails

This is the scenario I tested.

Suppose the consumer receives `deposit-7`.

1. Consumer fetches `deposit-7` from Kafka.
2. Consumer inserts `deposit-7` into `processed_events`.
3. Database operation succeeds.
4. Before committing the Kafka offset, I inject a failure.
5. Consumer exits without committing the message.
6. I restart the consumer.
7. Kafka redelivers `deposit-7`.
8. Consumer attempts to insert the same event ID.
9. PostgreSQL detects the primary-key conflict and does nothing.
10. `RowsAffected()` returns `0`.
11. The handler treats it as a duplicate and returns successfully.
12. The consumer commits the Kafka message.

The event ID is stored only once in the database.

**Why this works:** The database remembers the event even though Kafka did not receive the offset commit. On redelivery, the consumer recognizes the duplicate.

## 5. Why commit only after successful processing?

My consumer follows this order:

```text
Fetch message
     |
     v
Decode message
     |
     v
Process event in database
     |
     v
Processing successful?
     |
     +---- No ----> Return error; do not commit
     |
     +---- Yes ---> Commit Kafka offset
```

If processing fails, I don't commit the message. Kafka can deliver it again.

If processing succeeds but the commit fails, Kafka can also deliver it again. The database idempotency check protects against duplicate event recording.

This is why I use `FetchMessage` and `CommitMessages` instead of relying on automatic offset commits.

## 6. What if two consumers receive the same event?

Imagine two consumers attempt to insert the same event ID at nearly the same time.

Both execute:

```sql
INSERT INTO processed_events (event_id)
VALUES ($1)
ON CONFLICT (event_id) DO NOTHING;
```

The primary key constraint is enforced by PostgreSQL.

Only one insert can create the row. The other insert encounters the conflict and does nothing.

This protects the uniqueness of the event ID at the database level.

## 7. Important limitation: Event ID must be stable

Idempotency depends on receiving the same event ID when Kafka redelivers an event.

For example:

```json
{
  "event_id": "deposit-7",
  "type": "deposit",
  "account_id": "account-123",
  "amount_cents": 5000
}
```

If the producer generates a new event ID every time it retries publishing the same logical event, the consumer will see different IDs and cannot recognize them as duplicates.

Therefore, the producer should generate the event ID once and reuse it when retrying publication of that event.

## 8. What if the consumer must send a notification to the user?

This is a separate failure scenario from simply recording an event ID.

Suppose the consumer receives a deposit event and needs to send an email or push notification to the user.

There are two straightforward approaches, but both have a problem.

### Approach A: Insert event ID first, then send notification

The flow is:

1. Consumer receives the Kafka event.
2. Inserts the event ID into `processed_events`.
3. Database insert succeeds.
4. Consumer tries to send a notification.
5. Application crashes before the notification is sent.
6. Kafka redelivers the event.
7. Consumer finds the event ID in `processed_events`.
8. Consumer skips it as a duplicate.

**Problem:** The notification was never sent, and the consumer now considers the event already processed.

The notification can be lost.

### Approach B: Send notification first, then insert event ID

The flow is:

1. Consumer receives the Kafka event.
2. Sends the notification successfully.
3. Application crashes before inserting the event ID into `processed_events`.
4. Kafka redelivers the event.
5. Consumer does not find the event ID.
6. Consumer sends the notification again.

**Problem:** The user receives the same notification twice.

The notification can be duplicated.

### Why neither ordering is sufficient

| Ordering | Possible failure |
|---|---|
| Insert event ID → Send notification | Notification can be lost |
| Send notification → Insert event ID | Notification can be duplicated |

A PostgreSQL transaction cannot atomically commit a database operation and guarantee that an independent external service, such as an email provider, has delivered a notification.

### Production approach: Durable notification record

A common solution is to maintain a separate `notifications` table.

The consumer uses one database transaction to:

1. Insert the event ID into `processed_events`.
2. Insert a notification record into `notifications` with status `PENDING`.
3. Commit the transaction.

A separate notification worker handles delivery.

```text
Kafka Consumer
      |
      v
Database transaction
      |
      +---- Insert event ID into processed_events
      |
      +---- Insert notification as PENDING
      |
      v
Commit transaction
      |
      v
Commit Kafka offset
      |
      v
Notification Worker
      |
      v
Read PENDING notifications
      |
      v
Send notification
      |
      v
Mark notification as SENT
```

### What happens if the application crashes?

| Failure point | What happens |
|---|---|
| Before database transaction commits | Neither record is saved. Kafka can redeliver the event. |
| After transaction commits, before notification is sent | Notification remains `PENDING`. Worker can retry later. |
| After notification is sent, before marking it `SENT` | Worker may send the notification again. |
| After marking it `SENT` | Notification is recorded as completed. |

There is still a possibility of duplicate notification delivery if the provider accepts the notification but the worker crashes before marking it `SENT`.

To reduce this risk, use provider-supported idempotency keys where available. Otherwise, design for possible duplicate delivery.

**Important distinction:**

- `processed_events` tracks whether a Kafka event has been accepted for processing.
- `notifications` tracks whether a notification still needs to be delivered.

The Kafka consumer can finish processing an event while its notification is still pending.

This notification workflow is a production extension, not something currently implemented in my Kafka lab.

## 9. Trade-offs and limitations

| Approach | Advantage | Disadvantage |
|---|---|---|
| In-memory map | Simple and fast | Lost on restart; not shared across instances |
| PostgreSQL unique constraint | Persistent and concurrency-safe | Requires database storage and cleanup |
| Redis | Fast shared lookup | Adds another dependency; durability depends on configuration |

I chose PostgreSQL because my consumer already uses it and it provides a straightforward uniqueness guarantee.

### Storage growth

The `processed_events` table grows as more events are processed.

A production system needs a retention strategy. However, deleting records too early can allow an old event to be processed again if Kafka replays it.

The retention period must account for the maximum replay or redelivery window.

## 10. What guarantee does this provide?

My current design combines:

- Kafka at-least-once delivery.
- Manual offset commits after successful handling.
- PostgreSQL-based duplicate detection.
- A unique constraint on `event_id`.

This provides effectively-once event recording for a stable event ID within this implementation.

It does not provide end-to-end exactly-once processing across Kafka, PostgreSQL, and external services.

## 11. What I tested

### Test 1: Database unavailable

- Processed events up to `deposit-6`.
- Stopped PostgreSQL before processing `deposit-7`.
- Consumer retried the database operation three times.
- All attempts failed, so the consumer exited without committing the message.
- Restarted PostgreSQL and manually restarted the consumer.
- Kafka redelivered `deposit-7`, which was then processed successfully.

This demonstrated that an uncommitted event can be delivered again after recovery.

### Test 2: Database succeeds, but Kafka commit fails

- Consumer successfully inserted an event ID into PostgreSQL.
- Injected a failure before `CommitMessages`.
- Consumer exited without committing the message.
- Restarted the consumer.
- Kafka redelivered the same event.
- PostgreSQL detected the duplicate using `ON CONFLICT DO NOTHING`.
- `RowsAffected()` returned zero.
- Consumer treated the duplicate as successfully handled and committed the message.

This demonstrated duplicate detection after a processing-success/offset-commit-failure scenario.

## 12. Interview explanation

**Q: How do you handle duplicate Kafka messages?**

I use consumer-side idempotency with PostgreSQL. Every event has a stable event ID, and I store that ID in a table with a unique constraint. I use `INSERT ... ON CONFLICT DO NOTHING` to avoid inserting the same event ID twice.

I commit the Kafka offset only after successful handling. If the database operation succeeds but the Kafka offset commit fails, Kafka may redeliver the event. On redelivery, PostgreSQL detects the existing event ID, and the consumer treats it as a duplicate.

**Q: What if the consumer crashes after recording the event ID but before sending a notification?**

If I only use the processed-events table, the notification can be lost. The redelivered event will be treated as a duplicate.

For production, I would persist a pending notification in the same database transaction as the event ID, then use a separate worker to deliver and retry notifications. This way, notification delivery has its own durable tracking.

**Q: Does this give exactly-once processing?**

No. Kafka can still deliver a message more than once. My implementation uses at-least-once delivery with idempotent database handling to prevent duplicate event recording. I would not call it end-to-end exactly-once processing.

---

**Key takeaway:** Kafka may redeliver an event. Consumer idempotency protects database event recording, while external notification delivery needs its own durable retry mechanism.