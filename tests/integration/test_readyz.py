import httpx
import pytest

from yizhan.api.main import create_app
from yizhan.config import Settings

from ..conftest import free_port

pytestmark = pytest.mark.integration


async def test_readyz_ok_when_all_dependencies_up(client: httpx.AsyncClient):
    response = await client.get("/readyz")

    assert response.status_code == 200
    assert response.json() == {"postgres": "ok", "kafka": "ok", "redis": "ok"}


async def test_readyz_503_when_database_down(settings: Settings):
    closed_port = free_port()  # nothing is listening here
    broken = settings.model_copy(
        update={
            "database_url": f"postgresql+asyncpg://yizhan:yizhan@localhost:{closed_port}/yizhan"
        }
    )
    app = create_app(broken)

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            response = await client.get("/readyz")

    assert response.status_code == 503
    body = response.json()
    assert body["postgres"] == "down"
    assert body["kafka"] == "ok"
    assert body["redis"] == "ok"
