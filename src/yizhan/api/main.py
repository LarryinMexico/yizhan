from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from yizhan import __version__
from yizhan.api.bodylimit import BodyLimitMiddleware
from yizhan.api.errors import register_error_handlers
from yizhan.api.routes import applications, dashboard, deliveries, endpoints, health, messages
from yizhan.config import Settings, get_settings
from yizhan.db.session import create_engine, create_session_factory
from yizhan.queue.producer import create_producer


def create_app(settings: Settings | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        config = settings or get_settings()
        engine = create_engine(config.database_url)
        producer = create_producer(config.kafka_bootstrap_servers)
        # Short timeouts and no retries: a dead Redis must not stall requests, because
        # the rate limiter lets them through when it cannot count.
        redis = Redis.from_url(
            config.redis_url,
            socket_timeout=0.5,
            socket_connect_timeout=0.5,
            retry=Retry(NoBackoff(), 0),
        )
        await producer.start()
        app.state.settings = config
        app.state.engine = engine
        app.state.session_factory = create_session_factory(engine)
        app.state.producer = producer
        app.state.redis = redis
        try:
            yield
        finally:
            await producer.stop()
            await redis.aclose()
            await engine.dispose()

    app = FastAPI(title="Yizhan", version=__version__, lifespan=lifespan)
    app.add_middleware(BodyLimitMiddleware)
    register_error_handlers(app)
    app.include_router(health.router)
    app.include_router(applications.router)
    app.include_router(endpoints.router)
    app.include_router(messages.router)
    app.include_router(deliveries.router)
    app.include_router(dashboard.router)
    return app
