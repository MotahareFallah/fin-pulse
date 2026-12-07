# ADR 0002: Retry in place, and never park a message for an infrastructure outage

Status: accepted

## Context

A worker can fail on a message for very different reasons. A malformed payload will
never succeed. A database outage affects every message equally. A bug in the handler
fails the same way on every attempt. One policy for all of them is wrong: retrying a
poison message forever blocks its partition, and parking messages after N attempts
during an outage floods the DLQ with events that were never at fault.

## Decision

- Invalid messages (bad JSON or schema) go to the DLQ immediately.
- Infrastructure errors (database unreachable, deadlock, server shutting down) are
  never parked. The partition rewinds to the failed offset and retries with an
  exponentially growing, jittered delay (0.5 s up to 8 s) until the infrastructure is
  back.
- Any other error is retried 3 times with backoff, then parked in the DLQ with the
  reason, the source offset and the attempt count in its headers.
- Retries happen in place, in the partition that owns the message. There is no separate
  retry topic.

## Consequences

- A retry blocks one partition while it lasts. That is intended: the events of one
  account share a partition, and in-place retry keeps them in order. A retry topic
  would let later events of the same account overtake the failed one.
- During an outage the worker keeps polling, so it stays in its consumer group.
- If infrastructure errors are misclassified as other errors, healthy messages may be
  parked. The DLQ header records the exception, and the effects are idempotent, so a
  parked message can be replayed.
- Parked messages are not replayed automatically. A replay tool is not built yet.
- A bug that fails every message would fill the DLQ quickly. DLQ growth needs an alert,
  which comes with the metrics work.
