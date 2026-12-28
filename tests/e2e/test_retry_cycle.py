"""Retries from end to end: worker, scheduler and dead-letter topic (task 3.2)."""

import asyncio
import uuid
from collections.abc import Iterator
from datetime import datetime
from itertools import pairwise

import pytest
from aiokafka import AIOKafkaConsumer

from yizhan.queue.records import DlqRecord

from ..support.compose import Stack, worker_is_written

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.skipif(not worker_is_written(), reason="worker.py is not written yet"),
]


@pytest.fixture(scope="module")
def stack() -> Iterator[Stack]:
    stack = Stack(RETRY_SCHEDULE_SECONDS="1,1,1,1,1,1,1", RETRY_JITTER="0")
    stack.down()
    stack.up()
    yield stack
    stack.down()


async def dead_letters(bootstrap: str, delivery_id: str) -> list[DlqRecord]:
    """Every DLQ record for one delivery."""
    consumer = AIOKafkaConsumer(
        "deliveries.dlq", bootstrap_servers=bootstrap, auto_offset_reset="earliest"
    )
    await consumer.start()
    try:
        found, quiet = [], 0
        async with asyncio.timeout(30):
            while quiet < 3 or not found:  # keep reading a little after the first one
                batches = await consumer.getmany(timeout_ms=1000)
                quiet = 0 if batches else quiet + 1
                for batch in batches.values():
                    for message in batch:
                        record = DlqRecord.model_validate_json(message.value)
                        if record.delivery_id == uuid.UUID(delivery_id):
                            found.append(record)
        return found
    finally:
        await consumer.stop()


def test_c1_full_retry_cycle_ends_failed(stack: Stack):
    headers, _ = stack.endpoint({"mode": "status", "status": 500})
    stack.send(headers)

    [delivery] = stack.wait_for_status(headers, "failed", 1, within=30)

    attempts = stack.attempts(headers, delivery["id"])
    assert [a["attempt_no"] for a in attempts] == list(range(1, 9))
    times = [datetime.fromisoformat(a["created_at"]) for a in attempts]
    gaps = [(later - earlier).total_seconds() for earlier, later in pairwise(times)]
    assert min(gaps) >= 1
    [record] = asyncio.run(dead_letters(stack.kafka_bootstrap, delivery["id"]))
    assert record.reason == "attempts_exhausted"


def test_c2_recovers_when_receiver_heals(stack: Stack):
    headers, name = stack.endpoint({"mode": "status", "status": 500, "times": 3})
    stack.send(headers)

    [delivery] = stack.wait_for_status(headers, "succeeded", 1, within=30)

    assert len(stack.attempts(headers, delivery["id"])) == 4
    assert len(stack.received(name)) == 4
