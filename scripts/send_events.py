"""Send N money-conserving transfers straight to Kafka (bypasses the API).

Event ids are deterministic (<run>_<index>), so a run can be verified afterwards:
every id must appear in processed_events exactly once.

    uv run python scripts/send_events.py --run crash1 --count 20000
"""

import argparse
import asyncio
import json
import random

from aiokafka import AIOKafkaProducer

from fin_pulse.config import settings

ACCOUNTS = 1000  # seeded accounts: acc_00001 .. acc_01000


def make_event(run: str, i: int) -> tuple[bytes, bytes]:
    source, target = random.sample(range(1, ACCOUNTS + 1), 2)
    event = {
        "event_id": f"{run}_{i:06d}",
        "type": "transfer.requested",
        "timestamp": "2026-12-01T10:00:00Z",
        "payload": {
            "from_account": f"acc_{source:05d}",
            "to_account": f"acc_{target:05d}",
            "amount": random.randint(1, 100),
            "currency": "IRR",
        },
    }
    return json.dumps(event).encode(), f"acc_{source:05d}".encode()


async def main(run: str, count: int) -> None:
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap,
        acks="all",
        enable_idempotence=True,
        linger_ms=20,
    )
    await producer.start()
    try:
        for i in range(count):
            value, key = make_event(run, i)
            await producer.send(settings.topic_events, value=value, key=key)
        await producer.flush()
    finally:
        await producer.stop()
    print(f"sent {count} events with prefix '{run}_'")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", required=True)
    parser.add_argument("--count", type=int, default=20000)
    args = parser.parse_args()
    asyncio.run(main(args.run, args.count))
