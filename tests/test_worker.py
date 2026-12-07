"""Worker logic tests with fakes: no Kafka or Postgres needed."""

import json
from types import SimpleNamespace

import pytest
from aiokafka import TopicPartition
from asyncpg import exceptions as pg_errors

from fin_pulse.processing import Outcome
from fin_pulse.worker import handler
from fin_pulse.worker.handler import FailureStreaks

TP = TopicPartition("fin.events", 0)


class FakeDLQ:
    def __init__(self):
        self.sent = []

    async def send_and_wait(self, topic, value=None, key=None, headers=None):
        self.sent.append((topic, value, headers))


class FakeConsumer:
    def __init__(self):
        self.seeks = []

    def seek(self, tp, offset):
        self.seeks.append((tp, offset))


def msg(offset, body):
    value = body if isinstance(body, bytes) else json.dumps(body).encode()
    return SimpleNamespace(
        topic="fin.events", partition=0, offset=offset, key=b"acc_00001", value=value
    )


def valid(event_id, amount=100):
    return {
        "event_id": event_id,
        "type": "deposit.requested",
        "timestamp": "2026-11-12T10:00:00Z",
        "payload": {"account_id": "acc_00001", "amount": amount, "currency": "IRR"},
    }


async def run(messages, consumer=None, dlq=None, streaks=None):
    return await handler.run_partition(
        consumer or FakeConsumer(),
        TP,
        messages,
        None,
        dlq or FakeDLQ(),
        streaks or FailureStreaks(),
    )


@pytest.fixture
def sleeps(monkeypatch):
    """Record the retry delays instead of waiting for them."""
    recorded = []

    async def fake_sleep(seconds):
        recorded.append(seconds)

    monkeypatch.setattr(handler, "sleep", fake_sleep)
    return recorded


async def test_invalid_messages_go_to_dlq_without_retries(sleeps):
    dlq = FakeDLQ()
    msgs = [msg(3, b"not json{{"), msg(4, valid("evt_00000009", amount=-5))]
    assert await run(msgs, dlq=dlq) == 5
    assert len(dlq.sent) == 2
    assert all(topic == "fin.events.dlq" for topic, _, _ in dlq.sent)
    assert sleeps == []


async def test_valid_messages_are_processed_in_order(monkeypatch):
    seen = []

    async def fake_process(pool, event):
        seen.append(event.event_id)
        return Outcome("applied")

    monkeypatch.setattr(handler, "process_event", fake_process)
    msgs = [msg(5, valid("evt_00000001")), msg(6, valid("evt_00000002"))]
    assert await run(msgs) == 7
    assert seen == ["evt_00000001", "evt_00000002"]


async def test_infrastructure_failure_rewinds_and_is_never_parked(monkeypatch, sleeps):
    seen = []

    async def flaky(pool, event):
        if event.event_id == "evt_00000002":
            raise ConnectionError("db down")
        seen.append(event.event_id)
        return Outcome("applied")

    monkeypatch.setattr(handler, "process_event", flaky)
    consumer, dlq = FakeConsumer(), FakeDLQ()
    msgs = [
        msg(5, valid("evt_00000001")),
        msg(6, valid("evt_00000002")),
        msg(7, valid("evt_00000003")),
    ]
    assert await run(msgs, consumer=consumer, dlq=dlq) == 6
    assert seen == ["evt_00000001"]  # the third message is NOT processed: order kept
    assert consumer.seeks == [(TP, 6)]  # rewind so the failed message is re-read
    assert dlq.sent == []
    assert len(sleeps) == 1


async def test_retry_delay_grows_while_the_outage_lasts(monkeypatch, sleeps):
    async def down(pool, event):
        raise ConnectionError("db down")

    monkeypatch.setattr(handler, "process_event", down)
    streaks = FailureStreaks()
    for _ in range(4):
        await run([msg(5, valid("evt_00000001"))], streaks=streaks)
    assert len(sleeps) == 4
    for attempt, delay in enumerate(sleeps, start=1):
        ceiling = min(handler.MAX_DELAY_SECONDS, 0.5 * 2 ** (attempt - 1))
        assert ceiling / 2 <= delay <= ceiling


async def test_recovery_resets_the_delay(monkeypatch, sleeps):
    failures = [ConnectionError("db down")]

    async def process(pool, event):
        if failures:
            raise failures.pop()
        return Outcome("applied")

    monkeypatch.setattr(handler, "process_event", process)
    streaks = FailureStreaks()
    first = await run([msg(5, valid("evt_00000001"))], streaks=streaks)
    second = await run([msg(5, valid("evt_00000001"))], streaks=streaks)
    assert (first, second) == (5, 6)
    assert streaks.failed(TP) == 1  # counting started over after the success


async def test_persistent_error_is_parked_after_the_attempt_limit(monkeypatch, sleeps):
    attempts = []

    async def process(pool, event):
        attempts.append(event.event_id)
        if event.event_id == "evt_00000001":
            raise RuntimeError("bug")
        return Outcome("applied")

    monkeypatch.setattr(handler, "process_event", process)
    dlq = FakeDLQ()
    msgs = [msg(5, valid("evt_00000001")), msg(6, valid("evt_00000002"))]
    assert await run(msgs, dlq=dlq) == 7  # the partition moved on
    assert attempts == ["evt_00000001"] * handler.MAX_ATTEMPTS + ["evt_00000002"]
    assert len(dlq.sent) == 1
    headers = dict(dlq.sent[0][2])
    assert headers["attempts"] == str(handler.MAX_ATTEMPTS).encode()
    assert b"bug" in headers["reason"]
    assert len(sleeps) == handler.MAX_ATTEMPTS - 1


async def test_error_that_clears_up_is_not_parked(monkeypatch, sleeps):
    failures = [RuntimeError("flaky")]

    async def process(pool, event):
        if failures:
            raise failures.pop()
        return Outcome("applied")

    monkeypatch.setattr(handler, "process_event", process)
    dlq = FakeDLQ()
    assert await run([msg(5, valid("evt_00000001"))], dlq=dlq) == 6
    assert dlq.sent == []
    assert len(sleeps) == 1


def test_backoff_is_capped_and_never_overflows():
    for attempt in (1, 5, 50, 5000):
        assert 0 < handler.backoff_seconds(attempt) <= handler.MAX_DELAY_SECONDS


@pytest.mark.parametrize(
    "error",
    [
        ConnectionRefusedError,
        TimeoutError,
        pg_errors.ConnectionDoesNotExistError,
        pg_errors.DeadlockDetectedError,
        pg_errors.TooManyConnectionsError,
        pg_errors.AdminShutdownError,
    ],
)
def test_infrastructure_errors_are_recognised(error):
    assert issubclass(error, handler.INFRA_ERRORS)


@pytest.mark.parametrize(
    "error",
    [
        RuntimeError,
        ValueError,
        pg_errors.CheckViolationError,
        pg_errors.UniqueViolationError,
    ],
)
def test_other_errors_are_not_infrastructure(error):
    assert not issubclass(error, handler.INFRA_ERRORS)
