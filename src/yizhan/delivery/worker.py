"""The delivery worker (contracts sections 5 and 6).

OWNER: `handle_record` and `run` are written by hand. Their tests are
tests/integration/test_worker_handle_record.py (W1-W13) and tests/e2e/ (R1-R3, C1-C2).
"""

import asyncio
import enum
import logging
import random
import signal
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from yizhan.clock import utcnow
from yizhan.config import Settings, get_settings
from yizhan.db.session import create_engine, create_session_factory
from yizhan.delivery.safehttp import SafeHttpClient
from yizhan.queue.producer import create_producer
from yizhan.queue.records import DeliveryRecord
from yizhan.queue.topics import DELIVERIES_TOPIC

CONSUMER_GROUP = "delivery-workers"


class Outcome(enum.Enum):
    DELIVERED = "delivered"
    RETRY_SCHEDULED = "retry_scheduled"
    DEAD = "dead"
    ENDPOINT_GONE = "endpoint_gone"
    SKIPPED_UNKNOWN = "skipped_unknown"
    SKIPPED_NOT_PENDING = "skipped_not_pending"
    SKIPPED_DUPLICATE = "skipped_duplicate"
    SKIPPED_INVALID = "skipped_invalid"


@dataclass
class WorkerDeps:
    session_factory: async_sessionmaker[AsyncSession]
    http: SafeHttpClient
    producer: AIOKafkaProducer
    settings: Settings
    now: Callable[[], datetime]
    rng: random.Random


async def handle_record(record: DeliveryRecord, deps: WorkerDeps) -> Outcome:
    """Contracts section 6. For one record (delivery_id, attempt_no):

    1. Load the delivery with its message and endpoint.
       - Not found -> skip (SKIPPED_UNKNOWN).
       - status != 'pending' -> skip (SKIPPED_NOT_PENDING).
       - attempt_count >= attempt_no -> already recorded; skip (SKIPPED_DUPLICATE).
       - attempt_no != attempt_count + 1 -> invalid gap; log and skip (SKIPPED_INVALID).
       - Endpoint disabled or deleted -> set status = 'failed', no request, no attempt
         row (ENDPOINT_GONE).
    2. Build the signed request (section 8) and send it with the safe HTTP client.
    3. In ONE transaction: insert the attempt row, then update the delivery:
       - 2xx -> 'succeeded', attempt_count = attempt_no, next_attempt_at = NULL.
       - else if attempt_no >= MAX_ATTEMPTS -> 'failed', attempt_count = attempt_no,
         next_attempt_at = NULL (DEAD).
       - else attempt_count = attempt_no,
         next_attempt_at = now() + next_delay(attempt_no) (RETRY_SCHEDULED).
       - If the insert violates the unique constraint, another worker recorded this
         attempt first: roll back and skip (SKIPPED_DUPLICATE).
       - Always set updated_at = now().
    """
    raise NotImplementedError


async def run(deps: WorkerDeps, consumer: AIOKafkaConsumer, stop: asyncio.Event) -> None:
    """Consume until `stop` is set (contracts section 6).

    - Fetch at most WORKER_BATCH_SIZE records; at most WORKER_CONCURRENCY attempts in
      flight at once.
    - Commit offsets only after every record in the fetched batch has been handled.
    - A malformed record is published to the DLQ with reason "malformed_record", then
      counts as done.
    - On a DEAD outcome, publish a DLQ record with reason "attempts_exhausted" after the
      transaction has committed. Best effort: the database already holds the truth.
    - If PostgreSQL or Kafka is unavailable, do not commit; let the exception end the
      process. The restart policy brings it back and the records are redelivered.
    """
    raise NotImplementedError


async def _serve() -> None:
    settings = get_settings()
    engine = create_engine(settings.database_url)
    producer = create_producer(settings.kafka_bootstrap_servers)
    consumer = AIOKafkaConsumer(
        DELIVERIES_TOPIC,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=CONSUMER_GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    http = SafeHttpClient(
        timeout_seconds=settings.delivery_timeout_seconds,
        allow_insecure=settings.allow_insecure_endpoints,
    )
    deps = WorkerDeps(
        session_factory=create_session_factory(engine),
        http=http,
        producer=producer,
        settings=settings,
        now=utcnow,
        rng=random.Random(),
    )
    stop = asyncio.Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(signum, stop.set)

    await producer.start()
    await consumer.start()
    try:
        await run(deps, consumer, stop)
    finally:
        await consumer.stop()
        await producer.stop()
        await http.aclose()
        await engine.dispose()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(_serve())


if __name__ == "__main__":
    main()
