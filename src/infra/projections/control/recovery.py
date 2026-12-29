from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass
from decimal import Decimal
from functools import partial

from sqlalchemy import Nullable, Select, and_, literal, select
from sqlalchemy.ext.asyncio import async_sessionmaker

from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.event_store import EventSequenceModel
from src.infra.db.models.projection import (
    ProjectionCheckpointModel,
    ProjectionTargetModel,
)
from src.infra.db.session import WriteSession
from src.infra.projections.control.checkpoints import ProjectionCheckpoints
from src.infra.projections.control.exception import (
    InvalidProjectionCursorException,
    InvalidProjectionLimitException,
)
from src.infra.projections.control.targets import ProjectionTargets
from src.infra.projections.control.types import (
    ProjectionGroup,
    ProjectionRecoveryCursor,
    ProjectionRecoveryPage,
)

type EmptyProjectionKeys = Callable[
    [WriteSession, ProjectionGroup, tuple[str, ...]],
    Awaitable[Collection[str]],
]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ProjectionTargetRecovery:
    _sessions: async_sessionmaker[WriteSession]
    _retry: TransactionRetry

    async def process_page(
        self,
        group: ProjectionGroup,
        *,
        limit: int,
        cursor: ProjectionRecoveryCursor | None = None,
        find_empty: EmptyProjectionKeys | None = None,
    ) -> ProjectionRecoveryPage:
        if type(limit) is not int or limit < 1:
            raise InvalidProjectionLimitException()

        if cursor is not None and (
            cursor.group != group or not cursor.after or cursor.after >= cursor.through
        ):
            raise InvalidProjectionCursorException()

        return await self._retry.run(
            partial(self._restore, group, limit, cursor, find_empty)
        )

    async def _restore(
        self,
        group: ProjectionGroup,
        limit: int,
        cursor: ProjectionRecoveryCursor | None,
        find_empty: EmptyProjectionKeys | None,
    ) -> ProjectionRecoveryPage:
        async with self._sessions.begin() as session:
            page = self._select_page(group, limit, cursor)
            rows = (await session.execute(page)).all()
            missing: dict[str, int | None] = {}
            targets: dict[str, int] = {}
            ahead: list[str] = []

            for key, head, _, applied, target in rows:
                if (applied is not None and applied > head) or (
                    target is not None and target > head
                ):
                    ahead.append(key)
                    continue

                if applied is None:
                    missing[key] = None if target == head else int(head)

                elif applied < head and (target is None or target < head):
                    targets[key] = int(head)

            initialized = 0

            if missing and find_empty is not None:
                confirmed = await find_empty(session, group, tuple(missing))
                fresh = sorted(missing.keys() & set(confirmed))
                checkpoints = ProjectionCheckpoints(_session=session)
                initialized = await checkpoints.initialize_many(group, fresh)

                for key in fresh:
                    if (position := missing.pop(key)) is not None:
                        targets[key] = position

            restored = await ProjectionTargets(_session=session).mark_many(
                group, targets
            )

            next_cursor = None

            if rows and rows[-1].sequence_key < rows[-1].through:
                next_cursor = ProjectionRecoveryCursor(
                    group=group,
                    after=rows[-1].sequence_key,
                    through=rows[-1].through,
                )

            return ProjectionRecoveryPage(
                cursor=next_cursor,
                scanned=len(rows),
                initialized=initialized,
                restored=restored,
                missing_checkpoints=tuple(missing),
                ahead_of_source=tuple(ahead),
            )

    @staticmethod
    def _select_page(
        group: ProjectionGroup,
        limit: int,
        cursor: ProjectionRecoveryCursor | None,
    ) -> Select[str, Decimal, str, Decimal | None, Decimal | None]:
        source = EventSequenceModel
        checkpoint = ProjectionCheckpointModel
        target = ProjectionTargetModel
        key = source.sequence_key
        scope = source.sequence_name == group.sequence_name
        page = select(key, source.last_position).where(scope).order_by(key).limit(limit)

        if cursor is None:
            through = (
                select(key)
                .where(scope)
                .order_by(key.desc())
                .limit(1)
                .correlate(None)
                .scalar_subquery()
            )
        else:
            through = literal(cursor.through)
            page = page.where(key > cursor.after, key <= cursor.through)

        window = page.add_columns(through.label("through")).subquery()

        return (
            select(
                window.c.sequence_key,
                window.c.last_position,
                window.c.through,
                Nullable(checkpoint.applied_position),
                Nullable(target.target_position),
            )
            .select_from(window)
            .outerjoin(
                checkpoint,
                and_(
                    checkpoint.projection_group == group.projection_group,
                    checkpoint.generation == group.generation,
                    checkpoint.sequence_name == group.sequence_name,
                    checkpoint.sequence_key == window.c.sequence_key,
                ),
            )
            .outerjoin(
                target,
                and_(
                    target.projection_group == group.projection_group,
                    target.generation == group.generation,
                    target.sequence_name == group.sequence_name,
                    target.sequence_key == window.c.sequence_key,
                ),
            )
            .order_by(window.c.sequence_key)
        )
