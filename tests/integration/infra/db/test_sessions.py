from collections.abc import AsyncIterator
from dataclasses import replace
from decimal import Decimal

import pytest
from dishka import AsyncContainer
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.application.ports.transactional_manager import TransactionalManager
from src.infra.db.factory import CockroachSessionFactory
from src.infra.db.models.directory import DirectoryProgressModel
from src.infra.db.session import ReadSession, WriteSession
from src.infra.db.settings import CockroachSettings


@pytest.fixture(params=["SERIALIZABLE", "READ COMMITTED"])
def isolation(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture
async def read_session(
    isolation: str,
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
) -> AsyncIterator[ReadSession]:
    if isolation == "SERIALIZABLE":
        yield await queue_request.get(ReadSession)
        return

    settings = await queue_request.get(CockroachSettings)
    factory = CockroachSessionFactory(
        _settings=replace(settings, read_isolation_level=isolation),
    )
    sessions = factory.create_read_sessionmaker(migration_engine)

    async with sessions() as session:
        yield session


@pytest.mark.parametrize("commit", [True, False])
async def test_read_only_transaction_returns_connection(
    queue_request: AsyncContainer,
    read_session: ReadSession,
    isolation: str,
    commit: bool,
) -> None:
    writer = await queue_request.get(WriteSession)

    connection = await read_session.connection()
    driver = (await connection.get_raw_connection()).driver_connection

    assert await connection.get_isolation_level() == isolation
    assert await read_session.scalar(text("SHOW transaction_read_only")) == "on"

    if commit:
        await read_session.commit()
    else:
        await read_session.rollback()

    async with writer.begin():
        connection = await writer.connection()

        assert (await connection.get_raw_connection()).driver_connection is driver
        assert await connection.get_isolation_level() == "SERIALIZABLE"
        assert await writer.scalar(text("SHOW transaction_read_only")) == "off"

        writer.add(DirectoryProgressModel(guild_id="42", applied_position=Decimal(5)))

    assert await read_session.scalar(text("SHOW transaction_read_only")) == "on"


async def test_read_session_rejects_writes(read_session: ReadSession) -> None:
    with pytest.raises(DBAPIError) as error:
        async with read_session.begin():
            await read_session.execute(
                text(
                    "INSERT INTO directory_progress (guild_id, applied_position) "
                    "VALUES ('42', 1)"
                )
            )

    assert getattr(error.value.orig, "sqlstate", None) == "25006"
    assert await read_session.scalar(text("SHOW transaction_read_only")) == "on"


async def test_command_reader_sees_uncommitted_projection(
    queue_request: AsyncContainer,
) -> None:
    writer = await queue_request.get(WriteSession)
    manager = await queue_request.get(TransactionalManager)
    reader = await queue_request.get(DirectoryPositionReader)

    async with manager.transaction():
        writer.add(DirectoryProgressModel(guild_id="42", applied_position=Decimal(5)))
        await manager.flush()

        assert await reader.applied_position("42") == 5


async def test_page_isolation_is_independent_of_projection_reads(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
) -> None:
    settings = await queue_request.get(CockroachSettings)
    factory = CockroachSessionFactory(
        _settings=replace(
            settings,
            read_isolation_level="READ COMMITTED",
            inbox_page_isolation_level="SERIALIZABLE",
        ),
    )
    pages = factory.create_inbox_page_sessionmaker(migration_engine)
    projections = factory.create_read_sessionmaker(migration_engine)

    async with pages.begin() as page:
        connection = await page.connection()
        driver = (await connection.get_raw_connection()).driver_connection

        assert await connection.get_isolation_level() == "SERIALIZABLE"
        assert await page.scalar(text("SHOW transaction_read_only")) == "on"

    async with projections.begin() as projection:
        connection = await projection.connection()

        assert (await connection.get_raw_connection()).driver_connection is driver
        assert await connection.get_isolation_level() == "READ COMMITTED"
        assert await projection.scalar(text("SHOW transaction_read_only")) == "on"
