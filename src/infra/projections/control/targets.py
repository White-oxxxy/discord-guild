from collections.abc import Mapping
from dataclasses import asdict, dataclass
from decimal import Decimal
from itertools import batched

from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.projection import (
    ProjectionCheckpointModel,
    ProjectionTargetModel,
)
from src.infra.db.session import WriteSession
from src.infra.projections.control.exception import (
    InvalidProjectionLimitException,
    InvalidProjectionPositionException,
)
from src.infra.projections.control.types import ProjectionGroup


@dataclass(
    slots=True,
    kw_only=True,
)
class ProjectionTargets:
    _session: AsyncSession

    async def mark(
        self,
        group: ProjectionGroup,
        sequence_key: str,
        *,
        position: int,
    ) -> None:
        await self.mark_many(group, {sequence_key: position})

    async def mark_many(
        self,
        group: ProjectionGroup,
        positions: Mapping[str, int],
    ) -> int:
        if any(
            type(position) is not int or not 1 <= position < 2**64
            for position in positions.values()
        ):
            raise InvalidProjectionPositionException()

        row = ProjectionTargetModel
        scope = asdict(group)
        changed = 0

        for batch in batched(sorted(positions), 500):
            values = [
                {
                    **scope,
                    "sequence_key": key,
                    "target_position": Decimal(positions[key]),
                }
                for key in batch
            ]
            statement = insert(row).values(values)
            target = statement.excluded.target_position

            upsert = statement.on_conflict_do_update(
                index_elements=[
                    row.projection_group,
                    row.generation,
                    row.sequence_name,
                    row.sequence_key,
                ],
                set_={"target_position": target},
                where=row.target_position < target,
            ).returning(row.sequence_key)
            changed += len((await self._session.scalars(upsert)).all())

        return changed

    async def keys(
        self,
        group: ProjectionGroup,
        *,
        limit: int,
        after: str | None = None,
        through: str | None = None,
    ) -> list[str]:
        if type(limit) is not int or limit < 1:
            raise InvalidProjectionLimitException()

        key = ProjectionTargetModel.sequence_key
        statement = select(key).filter_by(**asdict(group))

        if after is not None:
            statement = statement.where(key > after)

        if through is not None:
            statement = statement.where(key <= through)

        keys = await self._session.scalars(statement.order_by(key).limit(limit))

        return list(keys)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ProjectionTargetCleanup:
    _sessions: async_sessionmaker[WriteSession]
    _retry: TransactionRetry

    async def clear_completed(self, group: ProjectionGroup, sequence_key: str) -> bool:
        key = {**asdict(group), "sequence_key": sequence_key}
        applied = select(ProjectionCheckpointModel.applied_position).filter_by(**key)
        row = ProjectionTargetModel
        statement = (
            delete(row)
            .filter_by(**key)
            .where(row.target_position <= applied.scalar_subquery())
            .returning(row.sequence_key)
            .execution_options(synchronize_session=False)
        )

        async def clear() -> bool:
            async with self._sessions.begin() as session:
                return await session.scalar(statement) is not None

        return await self._retry.run(clear)
