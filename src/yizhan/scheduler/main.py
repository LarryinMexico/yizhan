"""The retry scheduler (contracts section 9).

Kafka cannot deliver a record "later", so retry times are kept in PostgreSQL and this
process publishes each delivery when it falls due.
"""

import asyncio
import logging
import signal
from collections.abc import Callable
from datetime import datetime

from aiokafka import AIOKafkaProducer
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from yizhan.clock import utcnow
from yizhan.config import get_settings
from yizhan.db.models import PENDING, Delivery
from yizhan.db.session import create_engine, create_session_factory
from yizhan.queue.producer import create_producer, publish_delivery
from yizhan.queue.records import DeliveryRecord

logger = logging.getLogger(__name__)

PUBLISH_TIMEOUT_SECONDS = 10


async def run_once(
    session_factory: async_sessionmaker[AsyncSession],
    producer: AIOKafkaProducer,
    *,
    batch: int,
    now: datetime,
) -> int:
    """One pass, in one transaction. Returns how many deliveries were published."""
    async with session_factory() as session:
        # FOR UPDATE locks the chosen rows until commit; SKIP LOCKED makes a second
        # scheduler take other rows instead of waiting for these.
        due = (
            await session.execute(
                select(Delivery.id, Delivery.endpoint_id, Delivery.attempt_count)
                .where(Delivery.status == PENDING, Delivery.next_attempt_at <= now)
                .order_by(Delivery.next_attempt_at)
                .limit(batch)
                .with_for_update(skip_locked=True)
            )
        ).all()
        if not due:
            return 0

        # Publish before committing. If publishing fails, the rows stay due. A crash
        # after publishing sends the same records again, which the worker skips.
        async with asyncio.timeout(PUBLISH_TIMEOUT_SECONDS):
            await asyncio.gather(
                *(
                    publish_delivery(
                        producer,
                        endpoint_id=row.endpoint_id,
                        record=DeliveryRecord(
                            delivery_id=row.id,
                            attempt_no=row.attempt_count + 1,
                            enqueued_at=now,
                        ),
                    )
                    for row in due
                )
            )
        await session.execute(
            update(Delivery)
            .where(Delivery.id.in_([row.id for row in due]))
            .values(next_attempt_at=None, updated_at=now)
        )
        await session.commit()
        return len(due)


async def run(
    session_factory: async_sessionmaker[AsyncSession],
    producer: AIOKafkaProducer,
    *,
    batch: int,
    interval: float,
    stop: asyncio.Event,
    now: Callable[[], datetime] = utcnow,
) -> None:
    while not stop.is_set():
        published = 0
        try:
            published = await run_once(session_factory, producer, batch=batch, now=now())
        except Exception:  # the database or Kafka is unwell; the rows are still due
            logger.exception("scheduler pass failed")
        if published:
            logger.info("published %d due deliveries", published)
        if published < batch:  # caught up: sleep, unless asked to stop
            try:
                async with asyncio.timeout(interval):
                    await stop.wait()
            except TimeoutError:
                pass


async def _serve() -> None:
    settings = get_settings()
    engine = create_engine(settings.database_url)
    producer = create_producer(settings.kafka_bootstrap_servers)
    stop = asyncio.Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(signum, stop.set)

    await producer.start()
    try:
        await run(
            create_session_factory(engine),
            producer,
            batch=settings.scheduler_batch_size,
            interval=settings.scheduler_interval_seconds,
            stop=stop,
        )
    finally:
        await producer.stop()
        await engine.dispose()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(_serve())


if __name__ == "__main__":
    main()
