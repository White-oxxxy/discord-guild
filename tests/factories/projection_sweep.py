from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum
from time import monotonic

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.infra.adapters.transactional_manager.retry import TransactionRetry
from tests.factories.projection_discovery import Discovery, ProjectionExperiment


class Visit(StrEnum):
    SKIPPED = "skipped"
    STALE = "stale"
    ADVANCED = "advanced"


@dataclass(
    slots=True,
    kw_only=True,
)
class ProjectionSweep:
    sessions: async_sessionmaker[AsyncSession]
    clock: Callable[[], float] = monotonic
    queue: ProjectionExperiment = field(
        default_factory=lambda: ProjectionExperiment(Discovery.TARGET)
    )
    retry: TransactionRetry = field(default_factory=TransactionRetry)
    after: str = field(default="", init=False)
    through: str | None = field(default=None, init=False)
    pending: deque[str] = field(default_factory=deque, init=False)
    deadline: float = field(default=0, init=False)

    def reset(self) -> None:
        self.after = ""
        self.through = None
        self.pending.clear()
        self.deadline = 0

    async def _read(self) -> None:
        async with self.sessions.begin() as reader:
            through = self.through
            if through is None:
                through = await reader.scalar(text("SELECT max(guild) FROM ready"))
                if through is None:
                    return

            rows = await reader.scalars(
                text("""
                    SELECT guild FROM ready
                    WHERE guild > :after AND guild <= :through
                    ORDER BY guild LIMIT 16
                """),
                {"after": self.after, "through": through},
            )
            keys = rows.all()

        self.through = through
        self.pending.extend(keys)
        self.deadline = self.clock() + 1

    async def next_key(self) -> str | None:
        if self.clock() >= self.deadline:
            self.pending.clear()

        continuing = self.through is not None
        if not self.pending:
            await self.retry.run(self._read)

        if not self.pending and continuing:
            self.reset()
            await self.retry.run(self._read)

        if not self.pending:
            self.reset()
            return None

        guild = self.pending.popleft()
        self.after = guild

        if guild == self.through:
            self.reset()

        return guild

    async def visit(self, guild: str) -> Visit:
        async def apply() -> tuple[Visit, bool]:
            async with self.sessions.begin() as worker:
                progress = await self.queue.lock_progress(worker, guild)
                if progress is None:
                    return Visit.SKIPPED, False

                previous, target = progress
                if previous >= target:
                    return Visit.STALE, True

                through = previous + 1
                await self.queue.advance(worker, guild, previous, through)

                return Visit.ADVANCED, through == target

        async def clear() -> None:
            async with self.sessions.begin() as cleaner:
                await self.queue.clear_completed(cleaner, guild)

        outcome, completed = await self.retry.run(apply)

        if completed:
            await self.retry.run(clear)

        return outcome
