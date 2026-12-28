"""Contracts sections 5 and 6, one record at a time: real PostgreSQL, a real receiver."""

import asyncio
import json
import random
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from yizhan.config import Settings
from yizhan.db.models import Attempt, Delivery
from yizhan.db.session import create_engine, create_session_factory
from yizhan.delivery.safehttp import SafeHttpClient
from yizhan.delivery.signing import verify_signature
from yizhan.delivery.worker import Outcome, WorkerDeps, handle_record
from yizhan.queue.producer import create_producer
from yizhan.queue.records import DeliveryRecord

from ..conftest import RunningReceiver, free_port
from ..support.factories import (
    make_attempt,
    make_delivery,
    make_endpoint,
    make_message,
    make_tenant,
)

pytestmark = [
    pytest.mark.integration,
    # OWNER: delete this marker when you start on worker.py, so failures show as failures.
    pytest.mark.xfail(raises=NotImplementedError, reason="worker.py is not written yet"),
]

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


@pytest.fixture
async def deps(settings: Settings) -> AsyncIterator[WorkerDeps]:
    engine = create_engine(settings.database_url)
    producer = create_producer(settings.kafka_bootstrap_servers)
    await producer.start()
    http = SafeHttpClient(timeout_seconds=1, allow_insecure=True)
    yield WorkerDeps(
        session_factory=create_session_factory(engine),
        http=http,
        producer=producer,
        settings=settings,
        now=lambda: NOW,
        rng=random.Random(1),
    )
    await http.aclose()
    await producer.stop()
    await engine.dispose()


async def make_case(
    session: AsyncSession, url: str, *, endpoint: dict | None = None, **delivery
) -> Delivery:
    application, _ = await make_tenant(session)
    target = await make_endpoint(session, application, url=url, **(endpoint or {}))
    message = await make_message(session, application)
    return await make_delivery(session, message, target, **delivery)


def record(delivery: Delivery, attempt_no: int = 1) -> DeliveryRecord:
    return DeliveryRecord(delivery_id=delivery.id, attempt_no=attempt_no, enqueued_at=NOW)


async def state(session: AsyncSession, delivery: Delivery) -> tuple[Delivery, list[Attempt]]:
    await session.refresh(delivery)
    attempts = await session.scalars(
        select(Attempt).where(Attempt.delivery_id == delivery.id).order_by(Attempt.attempt_no)
    )
    return delivery, list(attempts)


async def test_w1_success(deps: WorkerDeps, db_session: AsyncSession, receiver: RunningReceiver):
    delivery = await make_case(db_session, receiver.url("a"))

    assert await handle_record(record(delivery), deps) is Outcome.DELIVERED

    delivery, [attempt] = await state(db_session, delivery)
    assert (attempt.attempt_no, attempt.status_code, attempt.error) == (1, 200, None)
    assert (delivery.status, delivery.attempt_count, delivery.next_attempt_at) == (
        "succeeded",
        1,
        None,
    )
    [request] = receiver.received("a")
    await db_session.refresh(delivery, ["message", "endpoint"])
    assert verify_signature(
        secret=delivery.endpoint.secret,
        headers=request["headers"],
        body=request["body"].encode(),
        now=NOW,
    )
    body = json.loads(request["body"])
    assert body["id"] == str(delivery.message_id)
    assert body["data"] == delivery.message.payload
    assert request["headers"]["yizhan-delivery-id"] == str(delivery.id)


async def test_w2_failure_schedules_retry(
    deps: WorkerDeps, db_session: AsyncSession, receiver: RunningReceiver
):
    receiver.control("a", "status", status=500, body="broken")
    delivery = await make_case(db_session, receiver.url("a"))

    assert await handle_record(record(delivery), deps) is Outcome.RETRY_SCHEDULED

    delivery, [attempt] = await state(db_session, delivery)
    assert (attempt.status_code, attempt.error, attempt.response_body) == (500, None, "broken")
    assert (delivery.status, delivery.attempt_count) == ("pending", 1)
    assert NOW + timedelta(seconds=8) <= delivery.next_attempt_at <= NOW + timedelta(seconds=12)


async def test_w3_timeout_is_failure(
    deps: WorkerDeps, db_session: AsyncSession, receiver: RunningReceiver
):
    receiver.control("a", "timeout")
    delivery = await make_case(db_session, receiver.url("a"))

    assert await handle_record(record(delivery), deps) is Outcome.RETRY_SCHEDULED

    _, [attempt] = await state(db_session, delivery)
    assert (attempt.status_code, attempt.error) == (None, "timeout")


async def test_w4_connect_error_is_failure(deps: WorkerDeps, db_session: AsyncSession):
    delivery = await make_case(db_session, f"http://127.0.0.1:{free_port()}/")

    assert await handle_record(record(delivery), deps) is Outcome.RETRY_SCHEDULED

    _, [attempt] = await state(db_session, delivery)
    assert (attempt.status_code, attempt.error) == (None, "connect_error")


async def test_w5_last_attempt_marks_failed(
    deps: WorkerDeps, db_session: AsyncSession, receiver: RunningReceiver
):
    receiver.control("a", "status", status=500)
    delivery = await make_case(db_session, receiver.url("a"), attempt_count=7)
    for number in range(1, 8):
        await make_attempt(db_session, delivery, attempt_no=number, status_code=500)

    assert await handle_record(record(delivery, attempt_no=8), deps) is Outcome.DEAD

    delivery, attempts = await state(db_session, delivery)
    assert (delivery.status, delivery.attempt_count, delivery.next_attempt_at) == (
        "failed",
        8,
        None,
    )
    assert len(attempts) == 8


async def test_w6_duplicate_record_is_skipped(
    deps: WorkerDeps, db_session: AsyncSession, receiver: RunningReceiver
):
    # A failing first attempt, so the delivery is still pending when the record repeats.
    receiver.control("a", "status", status=500)
    delivery = await make_case(db_session, receiver.url("a"))

    await handle_record(record(delivery), deps)
    assert await handle_record(record(delivery), deps) is Outcome.SKIPPED_DUPLICATE

    _, attempts = await state(db_session, delivery)
    assert len(attempts) == 1
    assert len(receiver.received("a")) == 1


@pytest.mark.parametrize("status", ["succeeded", "failed"])
async def test_w7_non_pending_is_skipped(
    deps: WorkerDeps, db_session: AsyncSession, receiver: RunningReceiver, status: str
):
    delivery = await make_case(db_session, receiver.url("a"), status=status)

    assert await handle_record(record(delivery), deps) is Outcome.SKIPPED_NOT_PENDING

    assert receiver.received("a") == []


async def test_w8_unknown_delivery_is_skipped(deps: WorkerDeps):
    unknown = DeliveryRecord(
        delivery_id="00000000-0000-0000-0000-000000000000", attempt_no=1, enqueued_at=NOW
    )

    assert await handle_record(unknown, deps) is Outcome.SKIPPED_UNKNOWN


@pytest.mark.parametrize("gone", [{"disabled": True}, {"deleted_at": NOW}])
async def test_w9_disabled_or_deleted_endpoint(
    deps: WorkerDeps, db_session: AsyncSession, receiver: RunningReceiver, gone: dict
):
    delivery = await make_case(db_session, receiver.url("a"), endpoint=gone)

    assert await handle_record(record(delivery), deps) is Outcome.ENDPOINT_GONE

    delivery, attempts = await state(db_session, delivery)
    assert (delivery.status, delivery.next_attempt_at) == ("failed", None)
    assert attempts == []
    assert receiver.received("a") == []


async def test_w10_concurrent_same_record(
    deps: WorkerDeps, db_session: AsyncSession, receiver: RunningReceiver
):
    receiver.control("a", "slow", delay=0.3)
    delivery = await make_case(db_session, receiver.url("a"))

    outcomes = await asyncio.gather(
        handle_record(record(delivery), deps), handle_record(record(delivery), deps)
    )

    assert outcomes.count(Outcome.DELIVERED) == 1
    assert set(outcomes) - {Outcome.DELIVERED} <= {
        Outcome.SKIPPED_DUPLICATE,
        Outcome.SKIPPED_NOT_PENDING,
    }
    delivery, attempts = await state(db_session, delivery)
    assert len(attempts) == 1
    assert delivery.attempt_count == 1


async def test_w11_blocked_address_is_failure(deps: WorkerDeps, db_session: AsyncSession):
    async def private(host: str, port: int) -> list[str]:
        return ["10.0.0.1"]

    deps.http = SafeHttpClient(timeout_seconds=1, allow_insecure=False, resolver=private)
    delivery = await make_case(db_session, "https://internal.test/hook")

    assert await handle_record(record(delivery), deps) is Outcome.RETRY_SCHEDULED

    _, [attempt] = await state(db_session, delivery)
    assert (attempt.status_code, attempt.error) == (None, "blocked_address")


async def test_w12_gap_in_attempt_number(
    deps: WorkerDeps, db_session: AsyncSession, receiver: RunningReceiver
):
    delivery = await make_case(db_session, receiver.url("a"))

    assert await handle_record(record(delivery, attempt_no=3), deps) is Outcome.SKIPPED_INVALID

    assert receiver.received("a") == []


async def test_w13_invariant_attempt_count(
    deps: WorkerDeps, db_session: AsyncSession, receiver: RunningReceiver
):
    receiver.control("a", "status", status=500, times=2)
    delivery = await make_case(db_session, receiver.url("a"))

    outcomes = [await handle_record(record(delivery, n), deps) for n in (1, 2, 3)]

    assert outcomes == [Outcome.RETRY_SCHEDULED, Outcome.RETRY_SCHEDULED, Outcome.DELIVERED]
    delivery, attempts = await state(db_session, delivery)
    assert delivery.attempt_count == len(attempts) == 3
    assert delivery.next_attempt_at is None
