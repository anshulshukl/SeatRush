import os
from collections.abc import AsyncIterator, Iterator

import pytest
from alembic.config import Config
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from testcontainers.community.postgres import PostgresContainer
from testcontainers.community.redis import RedisContainer
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import (
    CompositeWaitStrategy,
    ExecWaitStrategy,
    PortWaitStrategy,
)

from alembic import command
from app.core.config import settings


def _run_alembic_upgrade(async_db_url: str) -> None:
    alembic_cfg = Config("alembic.ini")
    alembic_cfg.set_main_option("sqlalchemy.url", async_db_url)
    previous = settings.database_url
    settings.database_url = async_db_url
    try:
        command.upgrade(alembic_cfg, "head")
    finally:
        settings.database_url = previous


@pytest.fixture(scope="session")
def postgres_url() -> Iterator[str]:
    """Provide an asyncpg PostgreSQL 16 URL via TEST_DATABASE_URL or testcontainers."""
    override_url = os.getenv("TEST_DATABASE_URL")
    if override_url:
        _run_alembic_upgrade(override_url)
        yield override_url
        return

    with PostgresContainer("postgres:16-alpine") as pg:
        sync_url = pg.get_connection_url()
        async_url = sync_url.replace("postgresql+psycopg2://", "postgresql+asyncpg://").replace(
            "postgresql://", "postgresql+asyncpg://"
        )
        _run_alembic_upgrade(async_url)
        yield async_url


@pytest.fixture
async def db_engine(postgres_url: str) -> AsyncIterator[AsyncEngine]:
    """Create a per-test async engine sized within Postgres max_connections=100."""
    engine = create_async_engine(
        postgres_url,
        pool_size=60,
        max_overflow=30,
        pool_timeout=60,
        pool_pre_ping=True,
    )
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest.fixture
def session_maker(db_engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Return an async session factory bound to the test Postgres engine."""
    return async_sessionmaker(db_engine, expire_on_commit=False, class_=AsyncSession)


@pytest.fixture(scope="session")
def redis_url() -> Iterator[str]:
    """Provide a Redis 7 URL via TEST_REDIS_URL or testcontainers."""
    override_url = os.getenv("TEST_REDIS_URL")
    if override_url:
        yield override_url
        return

    with RedisContainer("redis:7-alpine") as redis_ctr:
        host = redis_ctr.get_container_host_ip()
        port = redis_ctr.get_exposed_port(6379)
        yield f"redis://{host}:{port}/0"


@pytest.fixture(scope="session")
def rabbitmq_url() -> Iterator[str]:
    """Provide a RabbitMQ AMQP URL via TEST_RABBITMQ_URL or testcontainers."""
    override_url = os.getenv("TEST_RABBITMQ_URL")
    if override_url:
        yield override_url
        return

    container = (
        DockerContainer("rabbitmq:3.13-alpine")
        .with_env("RABBITMQ_DEFAULT_USER", "seatrush")
        .with_env("RABBITMQ_DEFAULT_PASS", "seatrush")
        .with_exposed_ports(5672)
    )
    with container as rmq:
        CompositeWaitStrategy(
            ExecWaitStrategy(["rabbitmq-diagnostics", "-q", "ping"]),
            PortWaitStrategy(5672),
        ).with_startup_timeout(60).wait_until_ready(rmq)
        host = rmq.get_container_host_ip()
        port = rmq.get_exposed_port(5672)
        yield f"amqp://seatrush:seatrush@{host}:{port}/"
