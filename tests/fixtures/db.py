import json
import os
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager, nullcontext
from pathlib import Path
from time import monotonic
from uuid import uuid4

import pytest
import pytest_asyncio
from dishka import AsyncContainer
from sqlalchemy import URL, make_url
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import ExecWaitStrategy

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.config_loader import load_config
from src.infra.db.factory import CockroachEngineFactory
from src.infra.db.models.base import BaseModel
from src.infra.db.settings import CockroachSettings
from tests.database import mark_database
from tests.ioc.database import engine_provider

COCKROACH_SCOPE = (
    "session"
    if os.getenv("GUILD_LOAD_TESTS") == "1" or os.getenv("TEST_COCKROACH_URL")
    else "module"
)


@pytest.fixture
async def event_models(container: AsyncContainer) -> DomainEventModelMapper:
    return await container.get(DomainEventModelMapper)


def cockroach_server(command: str) -> DockerContainer:
    ready = ExecWaitStrategy(
        ["cockroach", "sql", "--insecure", "--host=localhost", "-e", "SELECT 1"]
    )

    return (
        DockerContainer("cockroachdb/cockroach:v25.4.3")
        .with_command(command)
        .with_exposed_ports(26257)
        .waiting_for(ready)
    )


@pytest.fixture(scope=COCKROACH_SCOPE)
def cockroach_url(
    request: pytest.FixtureRequest,
    record_testsuite_property: Callable[[str, object], None],
) -> Iterator[str]:
    if url := os.getenv("TEST_COCKROACH_URL"):
        if not url.startswith("cockroachdb+asyncpg://"):
            raise ValueError("Expected a CockroachDB asyncpg URL")

        yield url

        return

    sql_memory = "1GiB" if os.getenv("GUILD_LOAD_TESTS") == "1" else "256MiB"
    database = cockroach_server(
        "start-single-node --insecure --external-io-dir=/tmp/guild-backups "
        "--store=type=mem,size=1GiB --cache=128MiB "
        f"--max-sql-memory={sql_memory}"
    )

    start = monotonic()

    with database:
        host = database.get_container_host_ip()
        port = database.get_exposed_port(26257)
        record_testsuite_property(
            "cockroach_start",
            f"{request.node.nodeid} {monotonic() - start:.3f}",
        )

        yield f"cockroachdb+asyncpg://root@{host}:{port}/defaultdb"


@pytest.fixture
def database_schema() -> str:
    return f"test_{uuid4().hex}"


@asynccontextmanager
async def temporary_database(cockroach_url: str, name: str) -> AsyncIterator[None]:
    admin = create_async_engine(cockroach_url)

    try:
        async with admin.begin() as connection:
            await connection.exec_driver_sql(f"CREATE DATABASE {name}")

        try:
            if os.getenv("TEST_COCKROACH_URL"):
                async with admin.begin() as connection:
                    await mark_database(connection, name)

            yield
        finally:
            await admin.dispose()

            async with admin.begin() as connection:
                await connection.exec_driver_sql(f"DROP DATABASE {name} CASCADE")
    finally:
        await admin.dispose()


@pytest_asyncio.fixture(scope=COCKROACH_SCOPE, loop_scope=COCKROACH_SCOPE)
async def queue_database(cockroach_url: str) -> AsyncIterator[str]:
    name = f"test_queue_{uuid4().hex}"

    async with temporary_database(cockroach_url, name):
        engine = create_async_engine(make_url(cockroach_url).set(database=name))

        try:
            async with engine.begin() as connection:
                await connection.run_sync(
                    BaseModel.metadata.create_all, checkfirst=False
                )
        finally:
            await engine.dispose()

        yield name


def _can_share_queue_schema(request: pytest.FixtureRequest) -> bool:
    return (
        "queue_request" in request.fixturenames and os.getenv("GUILD_LOAD_TESTS") != "1"
    )


@pytest.fixture
def shared_queue_database(request: pytest.FixtureRequest) -> str | None:
    if not _can_share_queue_schema(request):
        return None

    if request.node.get_closest_marker("migrated_queue") is not None:
        return None

    return request.getfixturevalue("queue_database")


@pytest.fixture
def prepared_queue_engine(request: pytest.FixtureRequest) -> AsyncEngine | None:
    if not _can_share_queue_schema(request):
        return None

    marker = request.node.get_closest_marker("migrated_queue")

    if marker is None or marker.kwargs.get("reuse_schema") is not True:
        return None

    return request.getfixturevalue("migrated_engine")


def configure_database(
    url: URL,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", str(config_path))
    monkeypatch.setenv("COCKROACH_PASSWORD", url.password or "")
    config_path.write_text(f"""
[cockroach]
host = {json.dumps(url.host)}
port = {url.port or 26257}
user = {json.dumps(url.username)}
database = "{url.database}"
""")


@pytest.fixture
async def migration_engine(
    cockroach_url: str,
    database_schema: str,
    shared_queue_database: str | None,
    prepared_queue_engine: AsyncEngine | None,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[AsyncEngine]:
    if prepared_queue_engine is not None:
        yield prepared_queue_engine
        return

    name = shared_queue_database or database_schema
    url = make_url(cockroach_url).set(database=name)
    configure_database(url, config_path, monkeypatch)

    database = (
        nullcontext()
        if shared_queue_database
        else temporary_database(cockroach_url, name)
    )

    async with database:
        engine = create_async_engine(url)

        try:
            if shared_queue_database:
                async with engine.begin() as connection:
                    for table in reversed(BaseModel.metadata.sorted_tables):
                        await connection.execute(table.delete())

            yield engine
        finally:
            await engine.dispose()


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
