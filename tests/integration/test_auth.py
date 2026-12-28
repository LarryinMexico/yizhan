"""Contracts section 3: signup, API keys, and the single error shape."""

import hashlib
from datetime import UTC, datetime
from typing import Annotated

import httpx
import pytest
from fastapi import Depends, FastAPI
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from yizhan.api.auth import require_application
from yizhan.db.models import ApiKey, Application

from ..support.factories import make_api_key, make_application

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def whoami_route(app: FastAPI) -> None:
    """A test-only protected route, so authentication is tested on its own."""

    @app.get("/_test/whoami")
    async def whoami(application: Annotated[Application, Depends(require_application)]) -> str:
        return str(application.id)


def assert_error(response: httpx.Response, status: int, code: str) -> None:
    assert response.status_code == status
    body = response.json()
    assert set(body) == {"error"}
    assert body["error"]["code"] == code
    assert body["error"]["message"]


async def test_signup_returns_key_once(client: httpx.AsyncClient, db_session: AsyncSession):
    response = await client.post("/v1/applications", json={"name": "acme"})

    assert response.status_code == 201
    body = response.json()
    assert body["name"] == "acme"
    assert body["api_key"].startswith("yz_")

    stored = (await db_session.execute(select(ApiKey))).scalar_one()
    assert str(stored.application_id) == body["id"]
    assert stored.key_hash == hashlib.sha256(body["api_key"].encode()).hexdigest()
    assert stored.prefix == body["api_key"][:12]
    assert body["api_key"] not in (stored.key_hash, stored.prefix)

    who = await client.get("/_test/whoami", headers={"Authorization": f"Bearer {body['api_key']}"})
    assert who.json() == body["id"]


async def test_missing_key_is_401(client: httpx.AsyncClient):
    assert_error(await client.get("/_test/whoami"), 401, "unauthorized")
    malformed = await client.get("/_test/whoami", headers={"Authorization": "Basic abc"})
    assert_error(malformed, 401, "unauthorized")


async def test_unknown_key_is_401(client: httpx.AsyncClient):
    response = await client.get("/_test/whoami", headers={"Authorization": "Bearer yz_nope"})
    assert_error(response, 401, "unauthorized")


async def test_revoked_key_is_401(client: httpx.AsyncClient, db_session: AsyncSession):
    application = await make_application(db_session)
    key = await make_api_key(db_session, application, revoked_at=datetime.now(UTC))

    response = await client.get("/_test/whoami", headers={"Authorization": f"Bearer {key}"})

    assert_error(response, 401, "unauthorized")


@pytest.mark.parametrize(
    "content",
    [b"{}", b'{"name": ""}', b'{"name": 5}', b"not json", b'{"name": "a\\u0000b"}'],
)
async def test_validation_error_shape(client: httpx.AsyncClient, content: bytes):
    response = await client.post(
        "/v1/applications", content=content, headers={"Content-Type": "application/json"}
    )
    assert_error(response, 422, "validation_error")


async def test_framework_errors_use_the_same_shape(client: httpx.AsyncClient):
    assert_error(await client.get("/v1/nothing-here"), 404, "not_found")
    assert_error(await client.delete("/healthz"), 405, "method_not_allowed")


async def test_oversized_body_is_413(client: httpx.AsyncClient, settings):
    body = b'{"name": "' + b"a" * settings.max_payload_bytes + b'"}'
    headers = {"Content-Type": "application/json"}

    declared = await client.post("/v1/applications", content=body, headers=headers)
    assert_error(declared, 413, "payload_too_large")

    async def chunks():  # no Content-Length: the size is only known while reading
        for start in range(0, len(body), 65536):
            yield body[start : start + 65536]

    streamed = await client.post("/v1/applications", content=chunks(), headers=headers)
    assert_error(streamed, 413, "payload_too_large")


async def test_unexpected_error_is_500_without_details(app: FastAPI, settings):
    @app.get("/_test/boom")
    async def boom() -> None:
        raise RuntimeError("secret internal detail")

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
            response = await http.get("/_test/boom")

    assert_error(response, 500, "internal_error")
    assert "secret internal detail" not in response.text
