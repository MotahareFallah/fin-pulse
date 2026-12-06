# Failure test 02: PostgreSQL unavailable while an event arrives

## Hypothesis

If PostgreSQL is unreachable when an event arrives, the worker neither loses the event
nor parks it in the DLQ. It keeps retrying with a growing delay and applies the event
once the database is back.

## Why it should hold

- Connection failures are classified as infrastructure errors (ADR 0002): the
  partition rewinds to the failed offset and retries with a delay that grows to 8
  seconds, and such errors never reach the DLQ.
- The offset is committed only after an event is handled, so the event stays in Kafka
  for as long as the database is down.

## Setup

- The Docker Compose stack of failure test 01, with the API and one worker running as
  containers.
- PostgreSQL stopped with `docker compose stop postgres` before the event is sent.

## Procedure

1. Stop PostgreSQL.
2. Send one deposit event (`evt_rty_0001`) through the API.
3. Watch the worker log for 25 seconds.
4. Start PostgreSQL again.
5. Read the worker log, consume the DLQ topic and run the ledger reconciliation.

## Result

Run on 2026-12-06.

| Check | Expected | Actual |
|---|---|---|
| API response while PostgreSQL is down | 202 | 202 |
| Worker retries with a delay | yes | yes, 4.4 to 7.8 s in the logged tail |
| Messages in the DLQ | 0 | 0 |
| Event applied after recovery | yes | yes, 49 s after the API accepted it |
| Reconciliation mismatches | 0 | 0 |

The error the worker saw was `socket.gaierror: Temporary failure in name resolution`:
with the container stopped, Docker DNS no longer resolves the `postgres` host name.
`gaierror` is a subclass of `OSError`, so it was classified as an infrastructure error.

## Reading the result

The hypothesis held for this run. The event survived roughly 49 seconds of outage, was
not parked, and was applied once when the database returned.

The API accepted the event while PostgreSQL was down because it only needs Kafka and
Redis. That is the point of the queue: ingestion keeps working during a database
outage.

## Limits

- One event, not a backlog.
- Only the "container stopped" form of outage was exercised. A database that hangs
  (timeouts), restarts (shutdown errors) or runs out of connections is covered only by
  the unit tests of the error classification.
- The log tail captured the late retries only. The early part of the backoff, growing
  from 0.5 seconds, is verified by a unit test, not by this run.
- Each retry also printed a full traceback in the worker log. Its source is not
  identified yet (the handler logs only a one-line warning), so the log is noisier
  than intended during an outage.
- A Kafka or Redis outage is a separate scenario.

## Lesson

The classification works on the exception type (`OSError` and the asyncpg error
families), not on the message text. That is what recognised a DNS failure, which looks
different from a refused connection, as the same kind of problem.
