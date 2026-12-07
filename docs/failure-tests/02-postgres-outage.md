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
2. Send one deposit event through the API (`evt_rty_0001` in run 1, `evt_rty_0002` in
   run 2).
3. Watch the worker log for 25 seconds.
4. Start PostgreSQL again.
5. Read the worker log, consume the DLQ topic and run the ledger reconciliation.

## Results

### Run 1, 2026-12-06

| Check | Expected | Actual |
|---|---|---|
| API response while PostgreSQL is down | 202 | 202 |
| Worker retries with a growing delay | yes | yes, 0.4 s, 0.9 s, ... up to 7.8 s |
| Messages in the DLQ | 0 | 0 |
| Event applied after recovery | yes | yes, 49 s after the API accepted it |
| Reconciliation mismatches | 0 | 0 |

The error the worker saw was `socket.gaierror: Temporary failure in name resolution`:
with the container stopped, Docker DNS no longer resolves the `postgres` host name.
`gaierror` is a subclass of `OSError`, so it was classified as an infrastructure error.

The worker log was noisy. asyncpg's pool logged a traceback about once per second
("Failed to restore the pool connection floor") while it tried to reconnect, and its
first error was `CannotConnectNowError` (the database system was shutting down).

### Run 2, 2026-12-07, after silencing the pool logger

Same procedure, with the worker image rebuilt after the log fix.

| Check | Expected | Actual |
|---|---|---|
| API response while PostgreSQL is down | 202 | 202 |
| Worker retries with a growing delay | yes | yes: 0.3, 0.9, 1.2, 2.3, 6.9, 5.9, 7.4, 7.0, 6.4 s |
| Tracebacks in the worker log | 0 | 0 |
| Messages in the DLQ | 0 | 0 |
| Event applied after recovery | yes | yes, 40 s after the API accepted it |
| Reconciliation mismatches | 0 | 0 |

Every delay lies in the range the backoff allows. The ceiling doubles from 0.5 s (0.5,
1, 2, 4, 8, 8, ...) and the jitter picks a value between half of it and all of it.

## Reading the result

The hypothesis held in both runs. The event survived 40 to 49 seconds of outage, was
never parked, and was applied once when the database returned.

The API accepted the event while PostgreSQL was down because it only needs Kafka and
Redis. That is the point of the queue: ingestion keeps working during a database
outage.

The first run also showed a side effect the unit tests could not: the log noise. The
cause was one logger level, and the second run confirmed the fix.

## Limits

- One event per run, not a backlog.
- Only the "container stopped" form of outage was exercised. A database that hangs
  (timeouts), restarts (shutdown errors) or runs out of connections is covered only by
  the unit tests of the error classification.
- Errors of the pool itself stay visible at ERROR level. Only its reconnect warnings
  are silenced.
- A Kafka or Redis outage is a separate scenario.

## Lesson

The classification works on the exception type (`OSError` and the asyncpg error
families), not on the message text. That is what recognised a DNS failure, which looks
different from a refused connection, as the same kind of problem.

A real outage test finds things unit tests do not. Here it was the volume of the log.
