# Failure test 01: worker killed in the middle of a backlog

## Hypothesis

If the worker is killed with SIGKILL while it is processing a backlog (no graceful
shutdown, no offset commit for the batch in flight), then after a restart every event
has taken effect exactly once: none lost, none applied twice, and the ledger still
reconciles.

## Why it should hold

- Offsets are committed only after a batch is fully handled, so a crash causes
  redelivery and never loss (at-least-once).
- Each event is applied in one PostgreSQL transaction that first inserts its event_id
  into processed_events (primary key). A redelivered event fails that claim and does
  nothing (ADR 0001).

## Setup

- Docker Compose stack: one Kafka broker (6 partitions), PostgreSQL, Redis.
- One worker container limited to 1 CPU and 512 MB.
- Laptop with 5 cores, 12 GB RAM and an SSD.
- 20,000 transfer events between the 1,000 seeded accounts, queued while the worker is
  stopped, so the whole backlog exists before the worker starts.

## Procedure

Run with `make crash-test` (`scripts/crash_test.sh`):

1. Record the total balance of all accounts.
2. Stop the worker and queue 20,000 transfers with `scripts/send_events.py`.
3. Start the worker, wait 4 seconds, then `docker compose kill -s SIGKILL worker`.
4. Start the worker again and wait until all 20,000 events are in `processed_events`.
5. Check the invariants below and count the `-> duplicate` lines in the worker log
   written since the kill.

## Result

Run `crash1796198891`, 2026-12-02.

| Check | Expected | Actual |
|---|---|---|
| Events processed | 20000 | 20000 |
| Events applied | 20000 | 20000 |
| Ledger entries | 40000 | 40000 |
| Total balance unchanged | 1000001000 | 1000001000 |
| Reconciliation mismatches | 0 | 0 |

At the moment of the kill 442 of the 20,000 events were done. After the restart the
worker received 42 events it had already applied before the crash and turned each one
into a `duplicate` no-op.

## Reading the result

The hypothesis held for this run. The 42 redeliveries show that the crash hit the
window between a database commit and its offset commit, which is exactly the case the
design is built for.

Transfers conserve money, so the balance check alone cannot reveal a transfer that was
applied twice. The checks that prove exactly-once are the applied count and the ledger
entry count: 42 double-applied transfers would have shown up as 84 extra ledger rows.

## Limits

- One run and one kill point (about 2% into the backlog). Other kill points and a
  larger backlog are still to be repeated.
- Only the worker process was killed. Kafka outages, a slow or restarted PostgreSQL and
  network partitions are separate scenarios.
- One worker, so consumer rebalancing between several workers was not exercised.
- `kill -9` stops the process. It does not model losing the machine or the disk.

## Lesson

The uncommitted window is bounded by one poll (at most 200 messages, `MAX_RECORDS`), so
a crash re-handles at most one batch, and 42 is consistent with that bound. The price
of at-least-once delivery is that each redelivered event costs one conflicting insert.
