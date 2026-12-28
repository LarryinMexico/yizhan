"""Contracts section 3, POST /v1/messages: fan-out and idempotency."""

import asyncio
from datetime import UTC, datetime

import httpx
import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from yizhan.db.models import Delivery, Message

from ..support.factories import make_endpoint, make_tenant

pytestmark = pytest.mark.integration

EVENT = {"event_type": "invoice.paid", "payload": {"amount": 1}}


async def count(session: AsyncSession, model: type) -> int:
    return await session.scalar(select(func.count()).select_from(model))


async def test_message_fans_out_to_matching_endpoints(
    client: httpx.AsyncClient, db_session: AsyncSession
):
    application, auth = await make_tenant(db_session)
    everything = await make_endpoint(db_session, application)
    matching = await make_endpoint(db_session, application, event_types=["invoice.paid", "x"])
    await make_endpoint(db_session, application, event_types=["user.created"])

    response = await client.post("/v1/messages", json=EVENT, headers=auth)

    assert response.status_code == 202
    body = response.json()
    assert body["event_type"] == "invoice.paid"
    assert {d["endpoint_id"] for d in body["deliveries"]} == {str(everything.id), str(matching.id)}
    assert {d["status"] for d in body["deliveries"]} == {"pending"}

    rows = (await db_session.scalars(select(Delivery))).all()
    assert len(rows) == 2
    assert all(row.attempt_count == 0 and row.next_attempt_at is None for row in rows)
    assert all(row.application_id == application.id for row in rows)


async def test_message_skips_disabled_and_deleted_endpoints(
    client: httpx.AsyncClient, db_session: AsyncSession
):
    application, auth = await make_tenant(db_session)
    live = await make_endpoint(db_session, application)
    await make_endpoint(db_session, application, disabled=True)
    await make_endpoint(db_session, application, deleted_at=datetime.now(UTC))
    other, _ = await make_tenant(db_session)
    await make_endpoint(db_session, other)  # another tenant's endpoint never matches

    response = await client.post("/v1/messages", json=EVENT, headers=auth)

    assert [d["endpoint_id"] for d in response.json()["deliveries"]] == [str(live.id)]


async def test_message_with_no_endpoints_is_accepted(
    client: httpx.AsyncClient, db_session: AsyncSession
):
    _, auth = await make_tenant(db_session)

    response = await client.post("/v1/messages", json=EVENT, headers=auth)

    assert response.status_code == 202
    assert response.json()["deliveries"] == []
    assert await count(db_session, Message) == 1


async def test_idempotency_key_returns_same_message(
    client: httpx.AsyncClient, db_session: AsyncSession
):
    application, auth = await make_tenant(db_session)
    await make_endpoint(db_session, application)
    headers = {**auth, "Idempotency-Key": "order-1"}

    first = await client.post("/v1/messages", json=EVENT, headers=headers)
    second = await client.post(
        "/v1/messages", json={"event_type": "other", "payload": {}}, headers=headers
    )

    assert first.status_code == 202
    assert second.status_code == 200
    assert second.json() == first.json()
    assert await count(db_session, Message) == 1
    assert await count(db_session, Delivery) == 1


async def test_idempotency_key_concurrent(client: httpx.AsyncClient, db_session: AsyncSession):
    application, auth = await make_tenant(db_session)
    await make_endpoint(db_session, application)
    headers = {**auth, "Idempotency-Key": "order-1"}

    responses = await asyncio.gather(
        *(client.post("/v1/messages", json=EVENT, headers=headers) for _ in range(10))
    )

    assert sorted(r.status_code for r in responses) == [200] * 9 + [202]
    assert len({r.json()["id"] for r in responses}) == 1
    assert await count(db_session, Message) == 1
    assert await count(db_session, Delivery) == 1


async def test_idempotency_key_scoped_to_application(
    client: httpx.AsyncClient, db_session: AsyncSession
):
    _, first_auth = await make_tenant(db_session)
    _, second_auth = await make_tenant(db_session)

    first = await client.post(
        "/v1/messages", json=EVENT, headers={**first_auth, "Idempotency-Key": "k"}
    )
    second = await client.post(
        "/v1/messages", json=EVENT, headers={**second_auth, "Idempotency-Key": "k"}
    )

    assert (first.status_code, second.status_code) == (202, 202)
    assert first.json()["id"] != second.json()["id"]


@pytest.mark.parametrize("event_type", ["", "has space", "a/b", "x" * 129, "trailing\n"])
async def test_invalid_event_type_is_422(
    client: httpx.AsyncClient, db_session: AsyncSession, event_type: str
):
    _, auth = await make_tenant(db_session)

    response = await client.post(
        "/v1/messages", json={"event_type": event_type, "payload": {}}, headers=auth
    )

    assert response.status_code == 422


@pytest.mark.parametrize(
    "payload",
    [
        b"[1]",
        b'"text"',
        b"null",
        b'{"a": "\\u0000"}',
        b'{"\\u0000": 1}',
        b'{"a": [NaN]}',
        b'{"a": Infinity}',
        b'{"a": "\\ud800"}',
    ],
)
async def test_payload_must_be_object(
    client: httpx.AsyncClient, db_session: AsyncSession, payload: bytes
):
    """It must be a JSON object, and one that PostgreSQL can store."""
    _, auth = await make_tenant(db_session)

    response = await client.post(
        "/v1/messages",
        content=b'{"event_type": "a", "payload": ' + payload + b"}",
        headers={**auth, "Content-Type": "application/json"},
    )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


@pytest.mark.parametrize("key", ["", "k" * 256])
async def test_idempotency_key_length(
    client: httpx.AsyncClient, db_session: AsyncSession, key: str
):
    _, auth = await make_tenant(db_session)

    response = await client.post(
        "/v1/messages", json=EVENT, headers={**auth, "Idempotency-Key": key}
    )

    assert response.status_code == 422


async def test_read_message_and_list(client: httpx.AsyncClient, db_session: AsyncSession):
    application, auth = await make_tenant(db_session)
    endpoint = await make_endpoint(db_session, application)
    _, intruder = await make_tenant(db_session)
    created = (await client.post("/v1/messages", json=EVENT, headers=auth)).json()

    fetched = await client.get(f"/v1/messages/{created['id']}", headers=auth)

    assert fetched.status_code == 200
    assert fetched.json()["payload"] == {"amount": 1}
    assert [d["endpoint_id"] for d in fetched.json()["deliveries"]] == [str(endpoint.id)]
    listed = await client.get("/v1/messages", headers=auth)
    assert [m["id"] for m in listed.json()["data"]] == [created["id"]]
    assert listed.json()["next_before"] is None

    assert (await client.get(f"/v1/messages/{created['id']}", headers=intruder)).status_code == 404
    assert (await client.get("/v1/messages", headers=intruder)).json()["data"] == []
    stolen = await client.get(f"/v1/messages?before={created['id']}", headers=intruder)
    assert stolen.status_code == 404
