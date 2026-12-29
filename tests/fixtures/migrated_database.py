import asyncio
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from pathlib import Path
from time import monotonic
from uuid import uuid4

import pytest
import pytest_asyncio
from alembic import command
from alembic.config import Config
from sqlalchemy import URL, Table, make_url, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine

from src.infra.db.models.base import BaseModel
from tests.fixtures.db import configure_database, temporary_database

type InitialRows = dict[Table, list[dict[str, object]]]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MigratedDatabase:
    name: str
    initial_rows: InitialRows


async def _check_database(connection: AsyncConnection, expected: str) -> None:
    database = await connection.scalar(text("SELECT current_database()"))

    if database != expected:
        pytest.fail("Expected a connection to the temporary database")


async def _initial_rows(url: URL) -> InitialRows:
    engine = create_async_engine(url)
    initial: InitialRows = {}

    try:
        async with engine.connect() as connection:
            assert url.database is not None
            await _check_database(connection, url.database)

            for table in BaseModel.metadata.sorted_tables:
                result = await connection.execute(table.select())
                initial[table] = [dict(row) for row in result.mappings()]

        return initial

    finally:
        await engine.dispose()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def migrated_database(
    cockroach_url: str,
    tmp_path_factory: pytest.TempPathFactory,
    request: pytest.FixtureRequest,
    record_testsuite_property: Callable[[str, object], None],
) -> AsyncIterator[MigratedDatabase]:
    name = f"test_{uuid4().hex}"
    url = make_url(cockroach_url).set(database=name)
    path = tmp_path_factory.mktemp("migrations") / "config.toml"

    async with temporary_database(cockroach_url, name):
        with pytest.MonkeyPatch.context() as patch:
            configure_database(url, path, patch)
            started = monotonic()
            await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")

        record_testsuite_property(
            "alembic_upgrade",
            f"{request.node.nodeid} {monotonic() - started:.3f}",
        )

        yield MigratedDatabase(name=name, initial_rows=await _initial_rows(url))


@pytest.fixture
async def migrated_engine(
    migrated_database: MigratedDatabase,
    cockroach_url: str,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[AsyncEngine]:
    url = make_url(cockroach_url).set(database=migrated_database.name)
    configure_database(url, config_path, monkeypatch)
    engine = create_async_engine(url)

    try:
        async with engine.begin() as connection:
            await _check_database(connection, migrated_database.name)

            for table in reversed(migrated_database.initial_rows):
                await connection.execute(table.delete())

            for table, rows in migrated_database.initial_rows.items():
                if rows:
                    await connection.execute(table.insert(), rows)

        yield engine

    finally:
        await engine.dispose()
