from collections.abc import Sequence
from dataclasses import asdict, dataclass
from decimal import Decimal
from itertools import batched

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.db.models.projection import (
    ProjectionCheckpointModel,
    ProjectionTargetModel,
)
from src.infra.projections.control.exception import (
    InvalidProjectionPositionException,
    StaleProjectionCheckpointException,
)
from src.infra.projections.control.types import ProjectionCheckpoint, ProjectionGroup


@dataclass(
    slots=True,
    kw_only=True,
)
class ProjectionCheckpoints:
    _session: AsyncSession

    async def initialize(self, group: ProjectionGroup, sequence_key: str) -> bool:
        return bool(await self.initialize_many(group, [sequence_key]))

    async def initialize_many(
        self,
        group: ProjectionGroup,
        sequence_keys: Sequence[str],
    ) -> int:
        row = ProjectionCheckpointModel
        scope = asdict(group)
        created = 0

        for batch in batched(sequence_keys, 500):
            values = [
                {**scope, "sequence_key": key, "applied_position": Decimal(0)}
                for key in batch
            ]
            statement = (
                insert(row)
                .values(values)
                .on_conflict_do_nothing()
                .returning(row.sequence_key)
            )
            created += len((await self._session.scalars(statement)).all())

        return created

    async def acquire(
        self,
        group: ProjectionGroup,
        sequence_key: str,
    ) -> ProjectionCheckpoint | None:
        key = {**asdict(group), "sequence_key": sequence_key}
        statement = (
            select(ProjectionCheckpointModel.applied_position)
            .filter_by(**key)
            .with_for_update(skip_locked=True)
        )
        applied = await self._session.scalar(statement)

        if applied is None:
            return None

        target = await self._session.scalar(
            select(ProjectionTargetModel.target_position).filter_by(**key)
        )

        return ProjectionCheckpoint(
            group=group,
            sequence_key=sequence_key,
            applied_position=int(applied),
            target_position=int(target) if target is not None else None,
        )

    async def advance(
        self,
        expected: ProjectionCheckpoint,
        *,
        through: int,
    ) -> None:
        if (
            type(through) is not int
            or expected.target_position is None
            or not expected.applied_position < through <= expected.target_position
        ):
            raise InvalidProjectionPositionException()

        row = ProjectionCheckpointModel
        statement = (
            update(row)
            .filter_by(**asdict(expected.group), sequence_key=expected.sequence_key)
            .where(row.applied_position == Decimal(expected.applied_position))
            .values(applied_position=Decimal(through))
            .returning(row.applied_position)
        )

        if await self._session.scalar(statement) is None:
            raise StaleProjectionCheckpointException()
