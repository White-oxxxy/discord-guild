from dataclasses import replace
from decimal import Decimal

import pytest
from dishka import AsyncContainer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.db.factory import CockroachSessionFactory
from src.infra.db.models.directory import DirectoryProgressModel
from src.infra.db.session import WriteSession
from src.infra.db.settings import CockroachSettings
from src.infra.readers.directory_position import SQLAlchemyDirectoryPositionReader


@pytest.mark.parametrize(
    ("isolation", "expected"),
    [("SERIALIZABLE", 1), ("READ COMMITTED", 2)],
)
async def test_projection_snapshot(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    isolation: str,
    expected: int,
) -> None:
    settings = await queue_request.get(CockroachSettings)
    factory = CockroachSessionFactory(
        _settings=replace(settings, read_isolation_level=isolation),
    )
    sessions = factory.create_read_sessionmaker(migration_engine)
    writer = await queue_request.get(WriteSession)

    async with writer.begin():
        writer.add(DirectoryProgressModel(guild_id="42", applied_position=Decimal(1)))

    async with sessions() as session:
        reader = SQLAlchemyDirectoryPositionReader(_session=session)

        async with session.begin():
            assert await reader.applied_position("42") == 1

            async with writer.begin():
                await writer.execute(
                    text(
                        "UPDATE directory_progress SET applied_position = 2 "
                        "WHERE guild_id = '42'"
                    )
                )

            assert await reader.applied_position("42") == expected

        assert await reader.applied_position("42") == 2
