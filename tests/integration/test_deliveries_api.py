import uuid
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from yizhan.db.models import Delivery

from ..support.factories import (
    make_attempt,
    make_delivery,
    make_endpoint,
    make_message,
    make_tenant,
)

pytestmark = pytest.mark.integration


async def test_list_deliveries_keyset_pagination(
    client: httpx.AsyncClient, db_session: AsyncSession
):
    application, auth = await make_tenant(db_session)
    endpoint = await make_endpoint(db_session, application)
    message = await make_message(db_session, application)
    base = datetime(2026, 1, 1, tzinfo=UTC)
    rows = [
        Delivery(
            id=uuid.uuid4(),
            message_id=message.id,
            endpoint_id=endpoint.id,
            application_id=application.id,
            created_at=base + timedelta(seconds=i // 7),  # many rows share a timestamp
        )
        for i in range(120)
    ]
    db_session.add_all(rows)
    await db_session.commit()

    seen: list[str] = []
    before, pages = None, []
    while True:
        params = {"limit": 50} | ({"before": before} if before else {})
        body = (await client.get("/v1/deliveries", params=params, headers=auth)).json()
        pages.append(len(body["data"]))
        seen += [item["id"] for item in body["data"]]
        before = body["next_before"]
        if before is None:
            break

    expected = sorted(rows, key=lambda row: (row.created_at, row.id), reverse=True)
    assert pages == [50, 50, 20]
    assert seen == [str(row.id) for row in expected]


async def test_delivery_filters(client: httpx.AsyncClient, db_session: AsyncSession):
    application, auth = await make_tenant(db_session)
    first = await make_endpoint(db_session, application)
    second = await make_endpoint(db_session, application)
    message = await make_message(db_session, application)
    failed = await make_delivery(db_session, message, first, status="failed")
    pending = await make_delivery(db_session, message, second)

    async def ids(**params) -> list[str]:
        body = (await client.get("/v1/deliveries", params=params, headers=auth)).json()
        return [item["id"] for item in body["data"]]

    assert await ids(status="failed") == [str(failed.id)]
    assert await ids(endpoint_id=str(second.id)) == [str(pending.id)]
    assert await ids(status="failed", endpoint_id=str(second.id)) == []
    for bad in ({"status": "bogus"}, {"limit": 0}, {"limit": 101}, {"before": "nope"}):
        response = await client.get("/v1/deliveries", params=bad, headers=auth)
        assert response.status_code == 422


async def test_get_delivery_includes_attempts_in_order(
    client: httpx.AsyncClient, db_session: AsyncSession
):
    application, auth = await make_tenant(db_session)
    endpoint = await make_endpoint(db_session, application)
    message = await make_message(db_session, application)
    delivery = await make_delivery(db_session, message, endpoint, attempt_count=3)
    for number in (2, 3, 1):
        await make_attempt(db_session, delivery, attempt_no=number, status_code=500)

    response = await client.get(f"/v1/deliveries/{delivery.id}", headers=auth)

    assert response.status_code == 200
    body = response.json()
    assert [attempt["attempt_no"] for attempt in body["attempts"]] == [1, 2, 3]
    assert body["attempt_count"] == 3

    _, intruder = await make_tenant(db_session)
    hidden = await client.get(f"/v1/deliveries/{delivery.id}", headers=intruder)
    assert hidden.status_code == 404
