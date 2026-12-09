"""Kafka wiring: poll batches, run partitions concurrently, commit offsets.

At-least-once: an offset is committed only after every earlier message in that
partition is fully handled. A crash after the DB commit but before the offset
commit causes a redelivery, which the idempotent claim in Postgres absorbs.
"""

import asyncio
import logging

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import CommitFailedError
from aiokafka.structs import OffsetAndMetadata
from prometheus_client import start_http_server

from fin_pulse.config import settings
from fin_pulse.worker import metrics
from fin_pulse.worker.handler import FailureStreaks, run_partition

log = logging.getLogger(__name__)

MAX_RECORDS = 200


async def run(stop: asyncio.Event) -> None:
    start_http_server(settings.worker_metrics_port)
    pool = await asyncpg.create_pool(settings.postgres_dsn, min_size=2, max_size=10)
    dlq = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap, acks="all", enable_idempotence=True
    )
    consumer = AIOKafkaConsumer(
        settings.topic_events,
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=settings.worker_group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await dlq.start()
    await consumer.start()
    log.info(
        "worker started, group=%s, metrics on :%s",
        settings.worker_group,
        settings.worker_metrics_port,
    )
    streaks = FailureStreaks()
    exported_lag: set[str] = set()
    try:
        while not stop.is_set():
            batch = await consumer.getmany(timeout_ms=1000, max_records=MAX_RECORDS)
            if batch:
                await _process_and_commit(consumer, batch, pool, dlq, streaks)
            try:
                await export_lag(consumer, exported_lag)
            except Exception as exc:
                # Monitoring must never stop the pipeline.
                log.warning("could not export the consumer lag: %r", exc)
    finally:
        await consumer.stop()
        await dlq.stop()
        await pool.close()
        log.info("worker stopped")


async def export_lag(consumer, exported: set[str]) -> None:
    """Publish the unread messages of every partition this worker owns.

    Partitions that moved to another worker are removed: otherwise they would keep
    reporting their old lag from here and the total over all workers would be wrong.
    """
    owned: set[str] = set()
    for tp in consumer.assignment():
        highwater = consumer.highwater(tp)
        if highwater is None:
            continue
        partition = str(tp.partition)
        owned.add(partition)
        position = await consumer.position(tp)
        metrics.CONSUMER_LAG.labels(partition).set(max(0, highwater - position))
    for partition in exported - owned:
        metrics.CONSUMER_LAG.remove(partition)
    exported.clear()
    exported.update(owned)


async def _process_and_commit(consumer, batch, pool, dlq, streaks) -> None:
    tps = list(batch)
    next_offsets = await asyncio.gather(
        *(run_partition(consumer, tp, batch[tp], pool, dlq, streaks) for tp in tps)
    )
    offsets = {
        tp: OffsetAndMetadata(nxt, "")
        for tp, nxt in zip(tps, next_offsets, strict=True)
    }
    try:
        await consumer.commit(offsets)
    except CommitFailedError:
        # A rebalance took our partitions; the new owner re-reads from the last
        # committed offset and the DB claim makes the replay harmless.
        log.warning("commit failed (rebalance?); messages will be redelivered")
