"""Contracts section 9: re-publishing deliveries whose retry time has passed."""

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from yizhan.config import Settings
from yizhan.db.models import Delivery
from yizhan.db.session import create_engine, create_session_factory
from yizhan.queue.records import DeliveryRecord
from yizhan.scheduler import main as scheduler
from yizhan.scheduler.main import run, run_once

from ..support.factories import make_endpoint, make_message, make_tenant
from ..support.kafka import tail

pytestmark = pytest.mark.integration

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
PAST = NOW - timedelta(seconds=1)


@pytest.fixture
async def sessions(settings: Settings):
    engine = create_engine(settings.database_url)
    yield create_session_factory(engine)
    await engine.dispose()


async def make_deliveries(session: AsyncSession, rows: list[dict]) -> list[Delivery]:
    application, _ = await make_tenant(session)
    endpoint = await make_endpoint(session, application)
    message = await make_message(session, application)
    deliveries = [
        Delivery(
            id=uuid.uuid4(),
            message_id=message.id,
            endpoint_id=endpoint.id,
            application_id=application.id,
            **row,
        )
        for row in rows
    ]
    session.add_all(deliveries)
    await session.commit()
    return deliveries


async def due_times(session: AsyncSession) -> list[datetime | None]:
    session.expire_all()
    return list(await session.scalars(select(Delivery.next_attempt_at)))


async def test_s1_due_delivery_is_published_once(
    db_session: AsyncSession, sessions, producer: AIOKafkaProducer, settings: Settings
):
    [delivery] = await make_deliveries(db_session, [{"next_attempt_at": PAST, "attempt_count": 2}])

    async with tail(settings.kafka_bootstrap_servers, "deliveries") as topic:
        first = await run_once(sessions, producer, batch=10, now=NOW)
        second = await run_once(sessions, producer, batch=10, now=NOW)
        records = await topic.read(1)

    assert (first, second) == (1, 0)
    [raw] = records
    record = DeliveryRecord.decode(raw.value)
    assert (record.delivery_id, record.attempt_no) == (delivery.id, 3)
    assert raw.key.decode() == str(delivery.endpoint_id)
    assert await due_times(db_session) == [None]


async def test_s2_future_delivery_is_not_published(
    db_session: AsyncSession, sessions, producer: AIOKafkaProducer
):
    later = NOW + timedelta(seconds=1)
    await make_deliveries(db_session, [{"next_attempt_at": later}])

    assert await run_once(sessions, producer, batch=10, now=NOW) == 0
    assert await due_times(db_session) == [later]


async def test_s3_non_pending_is_ignored(
    db_session: AsyncSession, sessions, producer: AIOKafkaProducer
):
    await make_deliveries(
        db_session,
        [
            {"status": "succeeded", "next_attempt_at": PAST},
            {"status": "failed", "next_attempt_at": PAST},
            {"next_attempt_at": None},  # already in the queue
        ],
    )

    assert await run_once(sessions, producer, batch=10, now=NOW) == 0


async def test_s4_two_schedulers_do_not_double_publish(
    db_session: AsyncSession, sessions, producer: AIOKafkaProducer, settings: Settings
):
    deliveries = await make_deliveries(db_session, [{"next_attempt_at": PAST}] * 200)

    async with tail(settings.kafka_bootstrap_servers, "deliveries") as topic:
        published = await asyncio.gather(
            run_once(sessions, producer, batch=200, now=NOW),
            run_once(sessions, producer, batch=200, now=NOW),
        )
        records = await topic.read(200)

    assert sum(published) == 200
    ids = [DeliveryRecord.decode(r.value).delivery_id for r in records]
    assert sorted(ids) == sorted(d.id for d in deliveries)


async def test_s4_locked_rows_are_skipped_not_waited_for(
    db_session: AsyncSession, sessions, producer: AIOKafkaProducer
):
    deliveries = await make_deliveries(db_session, [{"next_attempt_at": PAST}] * 3)

    async with sessions() as other:
        await other.execute(
            select(Delivery).where(Delivery.id == deliveries[0].id).with_for_update()
        )
        async with asyncio.timeout(5):  # would hang here without SKIP LOCKED
            assert await run_once(sessions, producer, batch=10, now=NOW) == 2


@pytest.fixture
def short_publish_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(scheduler, "PUBLISH_TIMEOUT_SECONDS", 0.2)


async def test_s5_publish_failure_rolls_back(
    db_session: AsyncSession, sessions, producer: AIOKafkaProducer, short_publish_timeout
):
    await make_deliveries(db_session, [{"next_attempt_at": PAST}])
    await producer.stop()  # a real producer that cannot publish

    with pytest.raises((KafkaError, TimeoutError)):
        await run_once(sessions, producer, batch=10, now=NOW)

    assert await due_times(db_session) == [PAST]


async def test_s6_batch_limit_and_order(
    db_session: AsyncSession, sessions, producer: AIOKafkaProducer, settings: Settings
):
    deliveries = await make_deliveries(
        db_session,
        [{"next_attempt_at": NOW - timedelta(seconds=i + 1)} for i in range(150)],
    )

    async with tail(settings.kafka_bootstrap_servers, "deliveries") as topic:
        assert await run_once(sessions, producer, batch=100, now=NOW) == 100
        records = await topic.read(100)

    published = {DeliveryRecord.decode(r.value).delivery_id for r in records}
    assert published == {d.id for d in deliveries[50:]}  # the 100 that waited longest


async def test_run_publishes_until_stopped_and_survives_failures(
    db_session: AsyncSession, sessions, producer: AIOKafkaProducer, short_publish_timeout
):
    await make_deliveries(db_session, [{"next_attempt_at": PAST}])
    stop = asyncio.Event()
    await producer.stop()
    task = asyncio.create_task(run(sessions, producer, batch=10, interval=0.05, stop=stop))
    await asyncio.sleep(1)  # several failing passes

    assert not task.done()
    assert await due_times(db_session) == [PAST]
    stop.set()
    async with asyncio.timeout(5):
        await task
