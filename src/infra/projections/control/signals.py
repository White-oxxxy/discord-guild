import asyncio
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import timedelta
from time import monotonic

from sqlalchemy import DateTime, func, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.projection import ProjectionSignalLimitModel
from src.infra.db.session import ReadSession, WriteSession
from src.infra.projections.control.exception import InvalidProjectionLimitException
from src.infra.projections.control.settings import ProjectionSignalSettings
from src.infra.projections.control.targets import ProjectionTargets
from src.infra.projections.control.types import ProjectionGroup, ProjectionSignalSlot


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ProjectionSignalLimiter:
    _writes: async_sessionmaker[WriteSession]
    _reads: async_sessionmaker[ReadSession]
    _retry: TransactionRetry
    _settings: ProjectionSignalSettings
    _clock: Callable[[], float] = monotonic

    async def acquire(
        self,
        group: ProjectionGroup,
        *,
        partitions: int,
    ) -> Iterator[ProjectionSignalSlot] | None:
        if type(partitions) is not int or partitions < 1:
            raise InvalidProjectionLimitException()

        interval = self._settings.interval_ms / 1000
        deadline = self._clock() + interval
        limit = min(partitions, self._settings.max_signals)

        async with asyncio.timeout(interval):
            turn = await self._retry.run(lambda: self._claim(group, deadline))

            if turn is None or self._clock() >= deadline:
                return None

            width = await self._retry.run(lambda: self._width(group, limit, deadline))

        return self._slots(turn, width, partitions, deadline)

    async def _claim(self, group: ProjectionGroup, deadline: float) -> int | None:
        if self._clock() >= deadline:
            return None

        row = ProjectionSignalLimitModel
        now = func.statement_timestamp(type_=DateTime(timezone=True))
        interval = timedelta(milliseconds=self._settings.interval_ms)
        statement = (
            update(row)
            .where(
                row.projection_group == group.projection_group,
                row.next_at <= now,
            )
            .values(next_at=now + interval, turn=row.turn + 1)
            .returning(row.turn)
        )

        async with self._writes.begin() as session:
            return await session.scalar(statement)

    async def _width(self, group: ProjectionGroup, limit: int, deadline: float) -> int:
        if self._clock() >= deadline:
            return 0

        async with self._reads() as session:
            targets = ProjectionTargets(_session=session)
            keys = await targets.keys(group, limit=limit)

        return len(keys)

    def _slots(
        self,
        turn: int,
        width: int,
        partitions: int,
        deadline: float,
    ) -> Iterator[ProjectionSignalSlot]:
        for slot in range(width):
            if self._clock() >= deadline:
                return

            yield ProjectionSignalSlot(
                partition=(turn - 1 + slot) % partitions,
                slot=slot,
                width=width,
            )
