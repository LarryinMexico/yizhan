"""The worker process as a whole (contracts section 6), on the full compose stack."""

import asyncio
import time
from collections.abc import Iterator

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from yizhan.queue.records import DlqRecord

from ..support.compose import Stack, worker_is_written

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.skipif(not worker_is_written(), reason="worker.py is not written yet"),
]


@pytest.fixture(scope="module")
def stack() -> Iterator[Stack]:
    # Low concurrency, so that killing the worker after 2 s really is mid-batch.
    stack = Stack(WORKER_CONCURRENCY="4")
    stack.down()
    stack.up()
    yield stack
    stack.down()


def test_r1_offsets_committed_after_processing(stack: Stack):
    headers, name = stack.endpoint()
    stack.send(headers, 20)
    stack.wait_for_status(headers, "succeeded", 20)

    stack.compose("stop", "worker")  # SIGTERM
    stack.compose("start", "worker")
    time.sleep(5)  # anything not committed would be redelivered now

    assert len(stack.received(name)) == 20


def test_r2_kill_mid_batch_loses_nothing(stack: Stack):
    headers, name = stack.endpoint({"mode": "slow", "delay": 1})
    stack.send(headers, 20)
    time.sleep(2)

    stack.compose("kill", "-s", "SIGKILL", "worker")
    finished_before_kill = sum(d["status"] == "succeeded" for d in stack.deliveries(headers))
    assert finished_before_kill < 20, "the kill came too late to prove anything"
    stack.compose("start", "worker")
    deliveries = stack.wait_for_status(headers, "succeeded", 20)

    assert sum(len(stack.attempts(headers, d["id"])) for d in deliveries) == 20
    assert len(stack.received(name)) >= 20  # duplicates are allowed, loss is not


async def publish_garbage_and_read_dlq(bootstrap: str) -> DlqRecord:
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap)
    consumer = AIOKafkaConsumer(
        "deliveries.dlq", bootstrap_servers=bootstrap, auto_offset_reset="earliest"
    )
    await producer.start()
    await consumer.start()
    try:
        await producer.send_and_wait("deliveries", b"this is not json")
        async with asyncio.timeout(30):
            while True:
                record = DlqRecord.model_validate_json((await consumer.getone()).value)
                if record.reason == "malformed_record":
                    return record
    finally:
        await consumer.stop()
        await producer.stop()


def test_r3_malformed_record_goes_to_dlq(stack: Stack):
    record = asyncio.run(publish_garbage_and_read_dlq(stack.kafka_bootstrap))
    headers, _ = stack.endpoint()
    stack.send(headers)

    assert record.delivery_id is None
    stack.wait_for_status(headers, "succeeded", 1, within=30)
