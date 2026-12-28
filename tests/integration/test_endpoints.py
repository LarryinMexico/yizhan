import asyncio
import base64
import uuid

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from yizhan.db.models import Endpoint

from ..support.factories import make_endpoint, make_tenant

pytestmark = pytest.mark.integration


async def test_create_endpoint_returns_secret_once(
    client: httpx.AsyncClient, db_session: AsyncSession
):
    _, auth = await make_tenant(db_session)

    created = await client.post(
        "/v1/endpoints",
        json={"url": "https://example.com/hook", "description": "prod"},
        headers=auth,
    )

    assert created.status_code == 201
    body = created.json()
    assert body["secret"].startswith("whsec_")
    assert len(base64.b64decode(body["secret"].removeprefix("whsec_"))) == 32
    assert body["event_types"] == []
    assert body["disabled"] is False

    fetched = await client.get(f"/v1/endpoints/{body['id']}", headers=auth)
    listed = await client.get("/v1/endpoints", headers=auth)
    assert "secret" not in fetched.json()
    assert [item["id"] for item in listed.json()["data"]] == [body["id"]]
    assert body["secret"] not in listed.text


@pytest.mark.parametrize(
    "body",
    [
        {"url": "not a url"},
        {"url": "https://example.com", "event_types": ["bad type!"]},
        {"url": "https://example.com", "description": "a\u0000b"},
        {},
    ],
)
async def test_invalid_endpoint_is_422(
    app: FastAPI, client: httpx.AsyncClient, db_session: AsyncSession, body: dict
):
    app.state.settings = app.state.settings.model_copy(update={"allow_insecure_endpoints": False})
    _, auth = await make_tenant(db_session)

    response = await client.post("/v1/endpoints", json=body, headers=auth)

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


async def test_endpoint_limit_enforced(client: httpx.AsyncClient, db_session: AsyncSession):
    application, auth = await make_tenant(db_session)
    for _ in range(10):
        await make_endpoint(db_session, application)

    response = await client.post("/v1/endpoints", json={"url": "https://example.com"}, headers=auth)

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


async def test_endpoint_limit_holds_under_concurrency(
    client: httpx.AsyncClient, db_session: AsyncSession
):
    _, auth = await make_tenant(db_session, endpoint_limit=3)

    responses = await asyncio.gather(
        *(
            client.post("/v1/endpoints", json={"url": "https://example.com"}, headers=auth)
            for _ in range(10)
        )
    )

    assert sorted(r.status_code for r in responses) == [201] * 3 + [422] * 7
    assert await db_session.scalar(select(func.count()).select_from(Endpoint)) == 3


async def test_endpoint_of_other_application_is_404(
    client: httpx.AsyncClient, db_session: AsyncSession
):
    owner, _ = await make_tenant(db_session)
    _, intruder_auth = await make_tenant(db_session)
    endpoint = await make_endpoint(db_session, owner)
    url = f"/v1/endpoints/{endpoint.id}"

    for response in (
        await client.get(url, headers=intruder_auth),
        await client.patch(url, json={"disabled": True}, headers=intruder_auth),
        await client.delete(url, headers=intruder_auth),
        await client.get(f"/v1/endpoints/{uuid.uuid4()}", headers=intruder_auth),
    ):
        assert response.status_code == 404
        assert response.json()["error"]["code"] == "not_found"

    await db_session.refresh(endpoint)
    assert endpoint.disabled is False and endpoint.deleted_at is None


async def test_delete_is_soft(client: httpx.AsyncClient, db_session: AsyncSession):
    application, auth = await make_tenant(db_session)
    endpoint = await make_endpoint(db_session, application)
    url = f"/v1/endpoints/{endpoint.id}"

    assert (await client.delete(url, headers=auth)).status_code == 204

    await db_session.refresh(endpoint)
    assert endpoint.deleted_at is not None
    assert (await client.get("/v1/endpoints", headers=auth)).json()["data"] == []
    assert (await client.get(url, headers=auth)).status_code == 404
    assert (await client.delete(url, headers=auth)).status_code == 404


async def test_patch_disabled_and_event_types(client: httpx.AsyncClient, db_session: AsyncSession):
    application, auth = await make_tenant(db_session)
    endpoint = await make_endpoint(db_session, application, description="keep me")
    url = f"/v1/endpoints/{endpoint.id}"

    response = await client.patch(
        url, json={"disabled": True, "event_types": ["invoice.paid"]}, headers=auth
    )

    assert response.status_code == 200
    body = response.json()
    assert body["disabled"] is True
    assert body["event_types"] == ["invoice.paid"]
    assert body["description"] == "keep me"
    assert "secret" not in body

    for invalid in ({"url": None}, {"disabled": None}, {"url": "ftp://example.com"}):
        assert (await client.patch(url, json=invalid, headers=auth)).status_code == 422
