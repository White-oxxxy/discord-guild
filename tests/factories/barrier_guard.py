from enum import StrEnum

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.db.models.base import BaseModel
from src.infra.db.models.directory import DirectoryProgressModel


class Guard(StrEnum):
    LOCK = "lock"
    OPTIMISTIC = "optimistic"
    SEPARATE = "separate"


class StaleGuardError(Exception):
    pass


async def prepare_progress(engine: AsyncEngine) -> None:
    async with engine.begin() as connection:
        await connection.run_sync(
            BaseModel.metadata.create_all,
            tables=[BaseModel.metadata.tables[DirectoryProgressModel.__tablename__]],
        )

    async with engine.begin() as connection:
        await connection.exec_driver_sql(
            "ALTER TABLE directory_progress ADD COLUMN revision INT8 NOT NULL DEFAULT 0"
        )


async def acquire(
    session: AsyncSession, strategy: Guard, *guilds: str
) -> dict[str, int]:
    revisions: dict[str, int] = {}
    statement = "SELECT revision FROM directory_progress WHERE guild_id = :guild"
    if strategy is Guard.LOCK:
        statement += " FOR UPDATE"

    for guild in sorted(set(guilds)):
        params = {"guild": guild}
        revision = await session.scalar(text(statement), params)

        if revision is None:
            await session.execute(
                text("""
                    INSERT INTO directory_progress (guild_id, applied_position)
                    VALUES (:guild, 0) ON CONFLICT DO NOTHING
                """),
                params,
            )
            revision = await session.scalar(text(statement), params)

        if revision is None:
            raise StaleGuardError

        revisions[guild] = revision

    return revisions


async def finish(
    session: AsyncSession, strategy: Guard, revisions: dict[str, int], *, advance: bool
) -> None:
    for guild, revision in revisions.items():
        params = {"guild": guild, "revision": revision}
        if advance and strategy is Guard.SEPARATE:
            await session.execute(
                text("""
                    UPDATE directory_progress SET applied_position = applied_position + 1
                    WHERE guild_id = :guild
                """),
                params,
            )

        statement = "UPDATE directory_progress SET revision = revision + 1"
        if advance and strategy is not Guard.SEPARATE:
            statement += ", applied_position = applied_position + 1"

        updated = await session.scalar(
            text(
                statement
                + """
                WHERE guild_id = :guild AND revision = :revision
                RETURNING revision
            """
            ),
            params,
        )
        if updated != revision + 1:
            raise StaleGuardError
