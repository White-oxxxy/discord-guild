import os
from collections.abc import AsyncIterator, Iterator
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import make_url
from sqlalchemy.ext.asyncio import AsyncEngine
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import HttpWaitStrategy

from src.bootstrap.ioc.container import create_container
from src.infra.config_loader import load_config
from src.infra.db.factory import CockroachEngineFactory
from src.infra.db.settings import CockroachSettings
from tests.ioc.database import engine_provider


@pytest.fixture(scope="session")
def cockroach_url() -> Iterator[str]:
    if url := os.getenv("TEST_COCKROACH_URL"):
        if not url.startswith("cockroachdb+asyncpg://"):
            raise ValueError("Expected a CockroachDB asyncpg URL")

        yield url

        return

    database = (
        DockerContainer("cockroachdb/cockroach:v25.4.3")
        .with_command(
            "start-single-node --insecure --store=type=mem,size=1GiB --cache=128MiB --max-sql-memory=128MiB"
        )
        .with_exposed_ports(26257, 8080)
        .waiting_for(HttpWaitStrategy(8080, "/health?ready=1"))
    )

    with database:
        host = database.get_container_host_ip()
        port = database.get_exposed_port(26257)

        yield f"cockroachdb+asyncpg://root@{host}:{port}/defaultdb"


@pytest.fixture
def database_schema() -> str:
    return f"test_{uuid4().hex}"


@pytest.fixture
async def database_engine(cockroach_url: str) -> AsyncIterator[AsyncEngine]:
    settings = load_config(CockroachSettings, "cockroach", "config/config.toml")
    factory = CockroachEngineFactory(_settings=settings)
    engine = factory.create(url=make_url(cockroach_url))

    try:
        yield engine
    finally:
        await engine.dispose()


@pytest.fixture
async def database_request(
    database_engine: AsyncEngine,
) -> AsyncIterator[AsyncContainer]:
    async with (
        create_container(engine_provider(database_engine)) as app,
        app() as request,
    ):
        yield request
