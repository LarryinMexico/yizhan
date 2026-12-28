"""Contracts section 11."""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import httpx
import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from yizhan.api import ratelimit
from yizhan.api.main import create_app
from yizhan.config import Settings

from ..conftest import free_port
from ..support.factories import make_tenant

pytestmark = pytest.mark.integration

MESSAGE = {"event_type": "invoice.paid", "payload": {}}
SIGNUP = {"name": "someone"}


@pytest.fixture(autouse=True)
def frozen_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep every request in one window, however slowly the test runs."""
    now = datetime(2026, 12, 1, 23, 0, 30, tzinfo=UTC)
    monkeypatch.setattr(ratelimit, "utcnow", lambda: now)


@asynccontextmanager
async def client_for(settings: Settings, ip: str = "203.0.113.9") -> AsyncIterator:
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app, client=(ip, 5000))
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
            yield http


async def post_messages(client: httpx.AsyncClient, auth: dict, count: int) -> list[int]:
    return [
        (await client.post("/v1/messages", json=MESSAGE, headers=auth)).status_code
        for _ in range(count)
    ]


async def test_message_rate_limit_returns_429_with_retry_after(
    settings: Settings, db_session: AsyncSession
):
    settings.rate_limit_messages_per_minute = 5
    _, auth = await make_tenant(db_session)

    async with client_for(settings) as client:
        assert await post_messages(client, auth, 5) == [202] * 5
        response = await client.post("/v1/messages", json=MESSAGE, headers=auth)

    assert response.status_code == 429
    assert response.json()["error"]["code"] == "rate_limited"
    assert response.headers["Retry-After"] == "30"  # the rest of this minute


async def test_limit_is_per_application(settings: Settings, db_session: AsyncSession):
    settings.rate_limit_messages_per_minute = 1
    _, first = await make_tenant(db_session)
    _, second = await make_tenant(db_session)

    async with client_for(settings) as client:
        assert await post_messages(client, first, 2) == [202, 429]
        assert await post_messages(client, second, 1) == [202]


async def test_daily_quota(settings: Settings, db_session: AsyncSession):
    _, auth = await make_tenant(db_session, daily_message_limit=3)

    async with client_for(settings) as client:
        assert await post_messages(client, auth, 3) == [202] * 3
        response = await client.post("/v1/messages", json=MESSAGE, headers=auth)

    assert response.status_code == 429
    assert response.headers["Retry-After"] == str(59 * 60 + 30)  # until midnight UTC


async def signups(client: httpx.AsyncClient, *forwarded_for: str | None) -> list[int]:
    statuses = []
    for value in forwarded_for:
        headers = {"X-Forwarded-For": value} if value else {}
        response = await client.post("/v1/applications", json=SIGNUP, headers=headers)
        statuses.append(response.status_code)
    return statuses


async def test_signup_limit_per_ip(settings: Settings):
    settings.rate_limit_signups_per_hour = 2

    # An untrusted peer cannot escape the limit by inventing X-Forwarded-For.
    async with client_for(settings) as client:
        assert await signups(client, "1.1.1.1", "2.2.2.2", "3.3.3.3") == [201, 201, 429]


async def test_signup_limit_uses_forwarded_ip_from_trusted_proxy(settings: Settings):
    settings = Settings(
        **{**settings.model_dump(), "trusted_proxy_cidrs": "10.9.0.0/24, 10.8.0.1/32"},
    )
    settings.rate_limit_signups_per_hour = 2

    async with client_for(settings, ip="10.9.0.5") as client:
        assert await signups(client, "1.1.1.1", "1.1.1.1, 9.9.9.9", "1.1.1.1") == [201, 201, 429]
        assert await signups(client, "2.2.2.2") == [201]  # a different client
        # Without a usable address, the proxy's own address is what gets counted.
        assert await signups(client, None, "nonsense", None) == [201, 201, 429]


async def test_fails_open_when_redis_down(
    settings: Settings, db_session: AsyncSession, caplog: pytest.LogCaptureFixture
):
    settings.redis_url = f"redis://127.0.0.1:{free_port()}/0"
    settings.rate_limit_messages_per_minute = 1
    settings.rate_limit_signups_per_hour = 1
    _, auth = await make_tenant(db_session)

    with caplog.at_level(logging.WARNING):
        async with client_for(settings) as client:
            assert await post_messages(client, auth, 2) == [202, 202]
            assert await signups(client, None, None) == [201, 201]

    assert "rate limiter unavailable" in caplog.text


async def test_repeated_idempotent_request_counts(settings: Settings, db_session: AsyncSession):
    settings.rate_limit_messages_per_minute = 2
    _, auth = await make_tenant(db_session)
    headers = {**auth, "Idempotency-Key": "order-1"}

    async with client_for(settings) as client:
        statuses = [
            (await client.post("/v1/messages", json=MESSAGE, headers=headers)).status_code
            for _ in range(3)
        ]

    assert statuses == [202, 200, 429]


async def test_invalid_request_does_not_count(settings: Settings, db_session: AsyncSession):
    settings.rate_limit_messages_per_minute = 1
    _, auth = await make_tenant(db_session)

    async with client_for(settings) as client:
        invalid = await client.post("/v1/messages", json={"event_type": "no"}, headers=auth)
        assert invalid.status_code == 422
        assert await post_messages(client, auth, 1) == [202]
