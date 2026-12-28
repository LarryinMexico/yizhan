import asyncio
from collections.abc import Awaitable, Callable

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from sqlalchemy import text

router = APIRouter()

CHECK_TIMEOUT_SECONDS = 2


@router.get("/healthz")
async def healthz() -> dict[str, str]:
    """Liveness: the process is up. Deliberately checks no dependencies."""
    return {"status": "ok"}


async def _check(probe: Callable[[], Awaitable[object]]) -> str:
    try:
        async with asyncio.timeout(CHECK_TIMEOUT_SECONDS):
            await probe()
    except Exception:
        return "down"
    return "ok"


@router.get("/readyz")
async def readyz(request: Request) -> JSONResponse:
    """Readiness: can this instance do useful work right now? Checks every dependency."""
    state = request.app.state

    async def postgres() -> None:
        async with state.session_factory() as session:
            await session.execute(text("SELECT 1"))

    async def kafka() -> None:
        await state.producer.client.fetch_all_metadata()

    async def redis() -> None:
        await state.redis.ping()

    names = ("postgres", "kafka", "redis")
    results = await asyncio.gather(_check(postgres), _check(kafka), _check(redis))
    body = dict(zip(names, results, strict=True))
    status_code = 200 if all(value == "ok" for value in body.values()) else 503
    return JSONResponse(body, status_code=status_code)
