"""Per-message and per-partition handling, independent of Kafka wiring.

Failure policy:
- an invalid message (bad JSON or schema) can never succeed: it goes to the DLQ at once;
- an infrastructure error (database unreachable, deadlock, ...) is not the message's
  fault, so the message is never parked: the partition rewinds and retries with growing
  delays until the infrastructure is back;
- any other error is retried a few times, then the message is parked in the DLQ.

Retrying in place blocks the partition, which keeps the events of one account in order.
"""

import json
import logging
import random
import time
from asyncio import sleep

from asyncpg import exceptions as pg_errors
from pydantic import ValidationError

from fin_pulse.config import settings
from fin_pulse.models import parse_event
from fin_pulse.processing import process_event
from fin_pulse.worker import metrics

log = logging.getLogger(__name__)

MAX_ATTEMPTS = 3
BASE_DELAY_SECONDS = 0.5
MAX_DELAY_SECONDS = 8.0

INFRA_ERRORS = (
    OSError,  # connection refused or reset, timeouts
    pg_errors.InterfaceError,
    pg_errors.PostgresConnectionError,
    pg_errors.TransactionRollbackError,  # deadlock, serialization failure
    pg_errors.InsufficientResourcesError,  # too many connections, out of memory
    pg_errors.OperatorInterventionError,  # server starting up or shutting down
)


def backoff_seconds(attempt: int) -> float:
    """Exponential delay for attempt 1, 2, 3, ... with jitter.

    Jitter keeps several workers from retrying in lockstep after a shared outage.
    """
    delay = min(MAX_DELAY_SECONDS, BASE_DELAY_SECONDS * 2 ** min(attempt - 1, 16))
    return delay * (0.5 + random.random() / 2)


class FailureStreaks:
    """Consecutive infrastructure failures per partition, to grow the retry delay."""

    def __init__(self) -> None:
        self._counts: dict = {}

    def failed(self, tp) -> int:
        self._counts[tp] = self._counts.get(tp, 0) + 1
        return self._counts[tp]

    def recovered(self, tp) -> None:
        self._counts.pop(tp, None)


async def handle_message(msg, pool, dlq) -> None:
    """Finish one message. Raises only when the caller must rewind and retry."""
    try:
        event = parse_event(json.loads(msg.value))
    except (ValueError, TypeError, ValidationError) as exc:
        await _send_to_dlq(dlq, msg, exc, attempts=1, kind="invalid")
        return

    for attempt in range(1, MAX_ATTEMPTS + 1):
        started = time.perf_counter()
        try:
            outcome = await process_event(pool, event)
        except INFRA_ERRORS:
            raise
        except Exception as exc:
            if attempt == MAX_ATTEMPTS:
                await _send_to_dlq(
                    dlq, msg, exc, attempts=attempt, kind="persistent_error"
                )
                return
            metrics.RETRIES.labels("other").inc()
            log.warning(
                "%s failed (attempt %s of %s): %r",
                event.event_id,
                attempt,
                MAX_ATTEMPTS,
                exc,
            )
            await sleep(backoff_seconds(attempt))
        else:
            metrics.PROCESSING_SECONDS.labels(event.type).observe(
                time.perf_counter() - started
            )
            metrics.EVENTS_PROCESSED.labels(event.type, outcome.status).inc()
            log.info(
                "%s -> %s %s", event.event_id, outcome.status, outcome.reason or ""
            )
            return


async def _send_to_dlq(dlq, msg, exc, attempts: int, kind: str) -> None:
    """Park a message that will not succeed, with the reason for a later look."""
    source = f"{msg.topic}:{msg.partition}:{msg.offset}"
    await dlq.send_and_wait(
        settings.topic_dlq,
        value=msg.value,
        key=msg.key,
        headers=[
            ("reason", str(exc)[:200].encode()),
            ("source", source.encode()),
            ("attempts", str(attempts).encode()),
        ],
    )
    metrics.DLQ_MESSAGES.labels(kind).inc()
    log.warning("message %s sent to the DLQ after %s attempt(s)", source, attempts)


async def run_partition(consumer, tp, messages, pool, dlq, streaks) -> int:
    """Handle a partition's messages in order; return the next offset to commit."""
    for msg in messages:
        try:
            await handle_message(msg, pool, dlq)
        except Exception as exc:
            kind = "infrastructure" if isinstance(exc, INFRA_ERRORS) else "other"
            metrics.RETRIES.labels(kind).inc()
            delay = backoff_seconds(streaks.failed(tp))
            log.warning(
                "%s offset=%s: %r, retrying in %.1fs", tp, msg.offset, exc, delay
            )
            # The consumer already advanced past this message: rewind to re-read it.
            consumer.seek(tp, msg.offset)
            await sleep(delay)
            return msg.offset
        streaks.recovered(tp)
    return messages[-1].offset + 1
