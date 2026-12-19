# Kafka Consumer Retry Mechanism

## 1. Why do we need retries?

When a Kafka consumer processes an event, its database operation or another dependency may temporarily fail.

For example:

- PostgreSQL is temporarily unavailable.
- A database connection is reset.
- A network timeout occurs.
- A transaction encounters a temporary conflict.

These failures do not necessarily mean the event is invalid. The dependency may recover after a short period.

Instead of immediately failing, the consumer can retry the operation.

However, retrying every error indefinitely is not a good approach.

## 2. How I implemented retries

In my Kafka lab, I implemented:

- Maximum 3 attempts.
- Exponential backoff.
- Retryable-error classification.
- Context cancellation support.
- Return the final error when retries are exhausted.

The processing flow is:

```text
Receive Kafka event
       |
       v
Process event in database
       |
       v
     Error?
       |
       +---- No ----> Return success
       |
       v
 Is error retryable?
       |
       +---- No ----> Return error immediately
       |
       v
 Attempts remaining?
       |
       +---- No ----> Return final error
       |
       v
 Wait using exponential backoff
       |
       v
 Retry operation
```

## 3. Why bounded retries?

I chose a maximum of 3 attempts rather than retrying forever.

Imagine PostgreSQL is unavailable for several minutes.

If the consumer retries indefinitely:

- The consumer can remain stuck processing one event.
- It may never make progress.
- Resources can remain occupied.
- The failure can become harder to detect and manage.

With bounded retries, the consumer eventually returns an error if the dependency does not recover.

In my current implementation, the consumer exits when processing returns an error. I manually restart it after restoring the database.

A production system would typically use process supervision or orchestration to restart the consumer, along with monitoring and alerting.

## 4. Why exponential backoff?

I use exponential backoff to increase the waiting time between retry attempts.

For example:

| Attempt | Action | Delay before next attempt |
|---|---|---|
| 1 | First attempt fails | 1 second |
| 2 | Second attempt fails | 2 seconds |
| 3 | Third attempt fails | No further retry |

The delay increases after each failed attempt.

Why?

If multiple consumers repeatedly retry a failed database or service at the same time, they can create additional load on an already unhealthy dependency.

Increasing the delay gives the dependency time to recover and reduces repeated requests.

In larger production systems, jitter is often added to avoid many consumers retrying at exactly the same time.

## 5. Retry only retryable errors

Not every error should be retried.

For example:

| Error | Retry? | Reason |
|---|---|---|
| Database temporarily unavailable | Yes | May recover |
| Connection reset | Yes | May be transient |
| Network timeout | Usually | May be temporary |
| Invalid SQL query | No | Retrying won't fix the query |
| Invalid event data | No | Same input will fail again |
| Context canceled | No | Caller has requested cancellation |

The retry classifier should distinguish transient failures from permanent failures.

For PostgreSQL, serialization failures (`40001`) and deadlocks (`40P01`) are common examples of errors that may be retried, usually by retrying the entire transaction.

The classifier in my lab is intentionally simple and is not a complete production-grade PostgreSQL error classifier.

## 6. Context cancellation

Retries should respect context cancellation.

For example, suppose the consumer is waiting for the next retry, but the application is shutting down or the context deadline expires.

It should not continue sleeping and retrying unnecessarily.

My retry mechanism checks the context before attempts and while waiting during backoff.

This allows cancellation to stop the retry process.

## 7. What happens when all retries fail?

This is an important failure scenario.

Suppose the consumer receives `deposit-7`, but PostgreSQL is unavailable.

1. Consumer receives the event.
2. First database attempt fails.
3. Waits 1 second.
4. Second attempt fails.
5. Waits 2 seconds.
6. Third attempt fails.
7. Retry mechanism returns the error.
8. Consumer does not commit the Kafka offset.
9. Consumer exits because processing returned an error.

After PostgreSQL is restored, I manually restart the consumer.

Kafka redelivers `deposit-7` because its offset was not committed.

The consumer processes it successfully.

This demonstrates why committing the Kafka offset only after successful processing matters.

## 8. Why not retry forever inside the consumer?

There are alternatives:

| Approach | Advantage | Disadvantage |
|---|---|---|
| Bounded retries | Limits processing time and repeated load | Requires recovery after exhaustion |
| Infinite retries | Keeps trying without manual intervention | Can block progress indefinitely |
| Bounded retries + process restart | Simple recovery with supervision | Needs restart policy and monitoring |
| Retry topic / delayed retry | Allows other events to progress | More infrastructure and ordering complexity |

For my lab, I chose bounded retries because the goal is to demonstrate transient failure handling without adding unnecessary infrastructure.

A production system may use a supervised consumer restart, delayed retry topics, or a dead-letter topic depending on its ordering and failure requirements.

## 9. What I tested

### Database unavailable during processing

I tested what happens when PostgreSQL becomes unavailable while the consumer is processing events.

1. Consumer successfully processed events up to `deposit-6`.
2. I stopped PostgreSQL before processing `deposit-7`.
3. The consumer attempted the database operation.
4. The first attempt failed with a connection-refused error.
5. It waited 1 second and retried.
6. The second attempt failed.
7. It waited 2 seconds and retried.
8. The third attempt failed.
9. Retry attempts were exhausted, and the consumer exited without committing `deposit-7`.
10. I restarted PostgreSQL and manually restarted the consumer.
11. Kafka redelivered `deposit-7`.
12. The event was processed successfully, followed by subsequent events.

This demonstrated bounded retries and Kafka redelivery after processing failure.

But in production consumer should not be restared instead

PostgreSQL is unavailable for 10 seconds - Retry with backoff
PostgreSQL is unavailable for 30 minutes  - Pause consumption, keep retrying periodically, alert operations
PostgreSQL is unavailable for several hours- Continue controlled recovery; retain uncommitted messages and escalate
Event has invalid JSON - DLQ
Event has unsupported event type - DLQ

Why not DLQ? Because deposit-7 may be a perfectly valid banking transaction. Sending it to DLQ because PostgreSQL is unavailable could delay or complicate a legitimate deposit.

## 10. Interview explanation

**Q: How do you handle temporary database failures in your Kafka consumer?**

I use bounded retries with exponential backoff. My current implementation allows three attempts and retries only errors classified as transient.

For example, if PostgreSQL is temporarily unavailable, the consumer retries after increasing delays. If all attempts fail, the error is returned and the Kafka offset is not committed.

In my lab, the consumer exits and I manually restart it after restoring PostgreSQL. In production, I would use process supervision, monitoring, and alerting to support recovery.

**Q: Why not retry every error?**

Some errors are permanent. For example, invalid event data or invalid SQL will not be fixed by retrying. Retrying those errors wastes resources.

**Q: Why use exponential backoff?**

It reduces repeated pressure on an unhealthy dependency and gives it time to recover.

**Q: What happens to the Kafka event after all retries fail?**

The consumer does not commit its offset. Kafka can deliver the event again when the consumer restarts.

**Q: Does retrying guarantee that the event will eventually succeed?**

No. It only provides additional attempts. The dependency may remain unavailable, or the event may contain invalid data. Monitoring and a recovery strategy are still necessary.

---

**Key takeaway:** Retry transient failures a limited number of times, use backoff to avoid overwhelming dependencies, and do not commit the Kafka offset when processing has failed.