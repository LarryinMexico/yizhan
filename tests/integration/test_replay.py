"""Contracts section 3: replaying a finished delivery."""

import httpx
import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from yizhan.config import Settings
from yizhan.db.models import Application, Delivery
from yizhan.queue.records import DeliveryRecord

from ..support.factories import make_delivery, make_endpoint, make_message, make_tenant
from ..support.kafka import tail

pytestmark = pytest.mark.integration


async def make_case(
    session: AsyncSession, **delivery
) -> tuple[Application, dict[str, str], Delivery]:
    application, auth = await make_tenant(session)
    endpoint = await make_endpoint(session, application)
    message = await make_message(session, application)
    return application, auth, await make_delivery(session, message, endpoint, **delivery)


async def count_deliveries(session: AsyncSession) -> int:
    return await session.scalar(select(func.count()).select_from(Delivery))


@pytest.mark.parametrize("status", ["failed", "succeeded"])
async def test_replay_failed_creates_new_delivery(
    client: httpx.AsyncClient, db_session: AsyncSession, settings: Settings, status: str
):
    _, auth, original = await make_case(db_session, status=status, attempt_count=8)
    before = (original.status, original.attempt_count, original.updated_at)

    async with tail(settings.kafka_bootstrap_servers, "deliveries") as topic:
        response = await client.post(f"/v1/deliveries/{original.id}/replay", headers=auth)
        [raw] = await topic.read(1)

    assert response.status_code == 202
    body = response.json()
    assert body["id"] != str(original.id)
    assert body["replay_of"] == str(original.id)
    assert (body["status"], body["attempt_count"]) == ("pending", 0)
    assert body["message_id"] == str(original.message_id)
    assert body["endpoint_id"] == str(original.endpoint_id)
    record = DeliveryRecord.decode(raw.value)
    assert (str(record.delivery_id), record.attempt_no) == (body["id"], 1)
    await db_session.refresh(original)
    assert (original.status, original.attempt_count, original.updated_at) == before


async def test_replay_pending_is_409(client: httpx.AsyncClient, db_session: AsyncSession):
    _, auth, delivery = await make_case(db_session)

    response = await client.post(f"/v1/deliveries/{delivery.id}/replay", headers=auth)

    assert response.status_code == 409
    assert response.json()["error"]["code"] == "conflict"
    assert await count_deliveries(db_session) == 1


async def test_replay_other_application_is_404(client: httpx.AsyncClient, db_session: AsyncSession):
    _, _, delivery = await make_case(db_session, status="failed")
    _, stranger = await make_tenant(db_session)

    response = await client.post(f"/v1/deliveries/{delivery.id}/replay", headers=stranger)

    assert response.status_code == 404
    assert await count_deliveries(db_session) == 1
