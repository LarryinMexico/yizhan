import asyncio
import socket
import time
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import httpx
import pytest
import uvicorn
from aiokafka import AIOKafkaProducer
from alembic import command
from alembic.config import Config
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from testcontainers.community.postgres import PostgresContainer
from testcontainers.community.redis import RedisContainer
from testcontainers.core.config import testcontainers_config
from testcontainers.core.container import DockerContainer, Reaper
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from yizhan.api.main import create_app
from yizhan.config import Settings
from yizhan.db.models import Base
from yizhan.queue.producer import create_producer
from yizhan.queue.topics import ensure_topics

from .support.receiver import Receiver, create_receiver

# Same images as compose.yaml, so tests run against what we deploy.
POSTGRES_IMAGE = "postgres:17.12-alpine"
REDIS_IMAGE = "redis:7.4.12-alpine"
KAFKA_IMAGE = "apache/kafka:4.3.2"


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def alembic_config(database_url: str) -> Config:
    config = Config(Path(__file__).resolve().parents[1] / "alembic.ini")
    config.set_main_option("sqlalchemy.url", database_url)
    return config


@pytest.fixture(scope="session")
def reaper() -> None:
    """Start Testcontainers' cleanup container (Ryuk) up front, and retry.

    On Docker Desktop its port is sometimes not published yet when the library asks for
    it, which failed about one run in three with "port 8080 is not available".
    """
    if testcontainers_config.ryuk_disabled:
        return
    for _ in range(5):
        try:
            Reaper.get_instance()
            return
        except ConnectionError:
            Reaper.delete_instance()
            time.sleep(1)
    Reaper.get_instance()  # still failing: let the error show


@pytest.fixture(scope="session")
def postgres_url(reaper: None) -> Iterator[str]:
    with PostgresContainer(
        POSTGRES_IMAGE, username="yizhan", password="yizhan", dbname="yizhan", driver="asyncpg"
    ) as container:
        url = container.get_connection_url()
        command.upgrade(alembic_config(url), "head")  # migrate once per test session
        yield url


@pytest.fixture(scope="session")
def redis_url(reaper: None) -> Iterator[str]:
    with RedisContainer(REDIS_IMAGE) as container:
        host = container.get_container_host_ip()
        yield f"redis://{host}:{container.get_exposed_port(6379)}/0"


@pytest.fixture(scope="session")
def kafka_bootstrap(reaper: None) -> Iterator[str]:
    """A single-node KRaft broker whose advertised address is the mapped host port."""
    port = free_port()
    broker = (
        DockerContainer(KAFKA_IMAGE)
        .with_bind_ports(9092, port)
        .with_env("KAFKA_NODE_ID", "1")
        .with_env("KAFKA_PROCESS_ROLES", "broker,controller")
        .with_env("KAFKA_LISTENERS", "PLAINTEXT://:9092,CONTROLLER://:9093")
        .with_env("KAFKA_ADVERTISED_LISTENERS", f"PLAINTEXT://localhost:{port}")
        .with_env(
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT"
        )
        .with_env("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT")
        .with_env("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
        .with_env("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
        .with_env("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
        .with_env("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
        .with_env("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
        .with_env("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
        .with_env("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
        .waiting_for(LogMessageWaitStrategy("Kafka Server started").with_startup_timeout(90))
    )
    with broker:
        bootstrap = f"localhost:{port}"
        asyncio.run(ensure_topics(bootstrap))
        yield bootstrap


@pytest.fixture
async def clean_state(postgres_url: str, redis_url: str) -> None:
    """Every test starts with empty tables and an empty Redis."""
    tables = ", ".join(table.name for table in Base.metadata.sorted_tables)
    engine = create_async_engine(postgres_url)
    async with engine.begin() as connection:
        await connection.execute(text(f"TRUNCATE {tables} CASCADE"))
    await engine.dispose()

    redis = Redis.from_url(redis_url)
    await redis.flushdb()
    await redis.aclose()


@pytest.fixture
def settings(
    postgres_url: str, kafka_bootstrap: str, redis_url: str, clean_state: None
) -> Settings:
    return Settings(
        database_url=postgres_url,
        kafka_bootstrap_servers=kafka_bootstrap,
        redis_url=redis_url,
        allow_insecure_endpoints=True,
    )


@pytest.fixture
def app(settings: Settings):
    return create_app(settings)


@pytest.fixture
async def client(app) -> AsyncIterator[httpx.AsyncClient]:
    """An HTTP client whose app has run its lifespan (producer and Redis are connected)."""
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
            yield http


@pytest.fixture
async def db_session(settings: Settings) -> AsyncIterator[AsyncSession]:
    engine = create_async_engine(settings.database_url)
    async with async_sessionmaker(engine, expire_on_commit=False)() as session:
        yield session
    await engine.dispose()


@pytest.fixture
async def producer(settings: Settings) -> AsyncIterator[AIOKafkaProducer]:
    producer = create_producer(settings.kafka_bootstrap_servers)
    await producer.start()
    yield producer
    await producer.stop()


@pytest.fixture
async def redis_client(settings: Settings) -> AsyncIterator[Redis]:
    redis = Redis.from_url(settings.redis_url)
    yield redis
    await redis.aclose()


class RunningReceiver(Receiver):
    base_url: str

    def url(self, name: str) -> str:
        return f"{self.base_url}/hook/{name}"


@pytest.fixture
async def receiver() -> AsyncIterator[RunningReceiver]:
    """The mock receiver on a real local port."""
    state = RunningReceiver()
    port = free_port()
    state.base_url = f"http://127.0.0.1:{port}"
    server = uvicorn.Server(
        uvicorn.Config(
            create_receiver(state),
            host="127.0.0.1",
            port=port,
            log_level="critical",
            lifespan="off",
            timeout_graceful_shutdown=0,  # do not wait for requests that are meant to hang
        )
    )
    task = asyncio.create_task(server.serve())
    while not server.started:  # noqa: ASYNC110  (uvicorn offers no event)
        await asyncio.sleep(0.01)
    yield state
    server.should_exit = True
    await task
