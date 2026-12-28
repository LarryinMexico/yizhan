import httpx
import pytest

from yizhan.api.main import create_app

pytestmark = pytest.mark.unit


async def test_healthz_returns_ok():
    transport = httpx.ASGITransport(app=create_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/healthz")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
