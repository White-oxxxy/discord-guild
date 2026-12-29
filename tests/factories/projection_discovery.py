from dataclasses import dataclass
from enum import StrEnum

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.domain.event_store.base import MEMBER_HISTORY
from src.infra.adapters.event_store.sequences import EventSequences
from src.infra.db.models.event_store import EventSequenceModel


class Discovery(StrEnum):
    DIRECT = "direct"
    TARGET = "target"
    MARKER = "marker"


SCAN = """
    SELECT s.sequence_key
    FROM event_sequences AS s
    LEFT JOIN checkpoints AS c ON c.guild = s.sequence_key
    WHERE s.sequence_name = 'member-history'
      AND s.last_position > COALESCE(c.applied, 0)
    ORDER BY s.sequence_key
    LIMIT 16
"""

READY = "SELECT guild FROM ready ORDER BY guild LIMIT 16"


@dataclass(
    frozen=True,
    slots=True,
)
class ProjectionExperiment:
    mode: Discovery

    async def create(self, engine: AsyncEngine) -> None:
        async with engine.begin() as connection:
            table = EventSequenceModel.metadata.tables["event_sequences"]
            await connection.run_sync(table.create)
            await connection.execute(
                text("""
                CREATE TABLE checkpoints (
                    guild STRING PRIMARY KEY,
                    applied DECIMAL(20,0) NOT NULL
                )
            """)
            )

            if self.mode == Discovery.TARGET:
                await connection.execute(
                    text("""
                    CREATE TABLE ready (
                        guild STRING PRIMARY KEY,
                        target DECIMAL(20,0) NOT NULL
                    )
                """)
                )

            elif self.mode == Discovery.MARKER:
                await connection.execute(
                    text("CREATE TABLE ready (guild STRING PRIMARY KEY)")
                )

    async def append(self, session: AsyncSession, guild: str) -> int:
        positions = await EventSequences(_session=session).allocate(
            MEMBER_HISTORY, guild, 1
        )
        position = positions.start

        if position == 1:
            await session.execute(
                text("INSERT INTO checkpoints VALUES (:guild, 0)"),
                {"guild": guild},
            )

        if self.mode == Discovery.TARGET:
            await session.execute(
                text("""
                INSERT INTO ready VALUES (:guild, :position)
                ON CONFLICT (guild) DO UPDATE SET target = excluded.target
            """),
                {"guild": guild, "position": position},
            )

        elif self.mode == Discovery.MARKER:
            await session.execute(
                text("""
                INSERT INTO ready VALUES (:guild) ON CONFLICT DO NOTHING
            """),
                {"guild": guild},
            )

        return position

    def query(self) -> str:
        return SCAN if self.mode == Discovery.DIRECT else READY

    async def candidates(self, session: AsyncSession) -> list[str]:
        return list(await session.scalars(text(self.query())))

    async def claim(self, session: AsyncSession, guild: str) -> tuple[int, int] | None:
        progress = await self.lock_progress(session, guild)

        if progress is None or progress[1] <= progress[0]:
            return None

        return progress

    async def lock_progress(
        self, session: AsyncSession, guild: str
    ) -> tuple[int, int] | None:
        params = {"guild": guild}
        applied = await session.scalar(
            text("""
            SELECT applied FROM checkpoints WHERE guild = :guild
            FOR UPDATE SKIP LOCKED
        """),
            params,
        )

        if applied is None:
            return None

        if self.mode == Discovery.TARGET:
            head = await session.scalar(
                text("SELECT target FROM ready WHERE guild = :guild"), params
            )
        else:
            head = await session.scalar(
                text("""
                SELECT last_position FROM event_sequences
                WHERE sequence_name = 'member-history' AND sequence_key = :guild
            """),
                params,
            )

        if head is None:
            return None

        return int(applied), int(head)

    async def advance(
        self, session: AsyncSession, guild: str, previous: int, through: int
    ) -> None:
        params = {"guild": guild, "previous": previous, "through": through}
        updated = await session.scalar(
            text("""
            UPDATE checkpoints SET applied = :through
            WHERE guild = :guild AND applied = :previous
            RETURNING applied
        """),
            params,
        )
        assert updated == through

    async def clear_completed(self, session: AsyncSession, guild: str) -> None:
        assert self.mode == Discovery.TARGET
        await session.execute(
            text("""
                DELETE FROM ready WHERE guild = :guild
                AND target <= (SELECT applied FROM checkpoints WHERE guild = :guild)
            """),
            {"guild": guild},
        )

    async def finish(
        self, session: AsyncSession, guild: str, previous: int, through: int
    ) -> None:
        await self.advance(session, guild, previous, through)
        params = {"guild": guild, "through": through}

        if self.mode == Discovery.TARGET:
            await session.execute(
                text("""
                DELETE FROM ready WHERE guild = :guild AND target <= :through
            """),
                params,
            )

        elif self.mode == Discovery.MARKER:
            await session.execute(
                text("""
                DELETE FROM ready WHERE guild = :guild AND EXISTS (
                    SELECT 1 FROM event_sequences
                    WHERE sequence_name = 'member-history'
                      AND sequence_key = :guild AND last_position <= :through
                )
            """),
                params,
            )
