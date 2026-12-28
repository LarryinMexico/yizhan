import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from yizhan.config import Settings
from yizhan.db.models import Delivery
from yizhan.queue.records import DeliveryRecord

from ..support.factories import make_endpoint, make_tenant
from ..support.kafka import tail

pytestmark = pytest.mark.integration

EVENT = {"event_type": "invoice.paid", "payload": {}}


async def test_post_message_publishes_one_record_per_delivery(
    client: httpx.AsyncClient, db_session: AsyncSession, settings: Settings
):
    application, auth = await make_tenant(db_session)
    for _ in range(3):
        await make_endpoint(db_session, application)

    async with tail(settings.kafka_bootstrap_servers, "deliveries") as topic:
        response = await client.post("/v1/messages", json=EVENT, headers=auth)
        records = await topic.read(3)

    deliveries = {d["id"]: d["endpoint_id"] for d in response.json()["deliveries"]}
    assert len(records) == 3
    for raw in records:
        record = DeliveryRecord.decode(raw.value)
        assert raw.key.decode() == deliveries[str(record.delivery_id)]
        assert record.attempt_no == 1


async def test_same_endpoint_same_partition(
    client: httpx.AsyncClient, db_session: AsyncSession, settings: Settings
):
    application, auth = await make_tenant(db_session)
    await make_endpoint(db_session, application)

    async with tail(settings.kafka_bootstrap_servers, "deliveries") as topic:
        for _ in range(20):
            await client.post("/v1/messages", json=EVENT, headers=auth)
        records = await topic.read(20)

    assert len(records) == 20
    assert len({record.partition for record in records}) == 1


async def test_duplicate_idempotency_key_publishes_nothing_more(
    client: httpx.AsyncClient, db_session: AsyncSession, settings: Settings
):
    application, auth = await make_tenant(db_session)
    await make_endpoint(db_session, application)
    headers = {**auth, "Idempotency-Key": "once"}

    async with tail(settings.kafka_bootstrap_servers, "deliveries") as topic:
        await client.post("/v1/messages", json=EVENT, headers=headers)
        await client.post("/v1/messages", json=EVENT, headers=headers)
        records = await topic.read(1)

    assert len(records) == 1


async def test_publish_failure_is_503_and_leaves_the_delivery_stuck(
    app: FastAPI, client: httpx.AsyncClient, db_session: AsyncSession
):
    """The known phase 1 gap (contracts section 3): the row is committed, the record is
    lost. Phase 2 fixes it with an outbox; until then this documents it."""
    application, auth = await make_tenant(db_session)
    await make_endpoint(db_session, application)
    await app.state.producer.stop()

    response = await client.post("/v1/messages", json=EVENT, headers=auth)

    assert response.status_code == 503
    assert response.json()["error"]["code"] == "unavailable"
    stuck = (await db_session.scalars(select(Delivery))).one()
    assert (stuck.status, stuck.next_attempt_at, stuck.attempt_count) == ("pending", None, 0)
