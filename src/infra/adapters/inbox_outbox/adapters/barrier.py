from dataclasses import dataclass
from decimal import Decimal
from uuid import UUID

from sqlalchemy import ColumnElement, Numeric, Select, and_, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.exception.quarantine import (
    StaleBarrierRevisionException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope
from src.infra.db.models.directory import DirectoryProgressModel
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)


class InboxBarrierQuery:
    _source = "Collector"
    _aggregate = "DiscordObservation"

    @classmethod
    def applies(
        cls, subscription: InboxSubscription, source: str, aggregate: str
    ) -> bool:
        return (
            subscription in (InboxSubscription.COMMAND, InboxSubscription.EVIDENCE)
            and source == cls._source
            and aggregate == cls._aggregate
        )

    @staticmethod
    def restriction(guild_id: str) -> ColumnElement[bool]:
        barrier = InboxProcessingBarrierModel

        return (
            select(barrier.id)
            .where(
                or_(barrier.scope != BarrierScope.GUILD, barrier.scope_key == guild_id)
            )
            .exists()
        )

    @classmethod
    async def restricts(cls, session: AsyncSession, guild_id: str) -> bool:
        return bool(await session.scalar(select(cls.restriction(guild_id))))

    @staticmethod
    async def active(session: AsyncSession) -> bool:
        barriers = select(InboxProcessingBarrierModel.id).exists()

        return bool(await session.scalar(select(barriers)))

    @classmethod
    def directory(cls) -> ColumnElement[bool]:
        row = InboxDeliveryModel

        return and_(
            row.subscription.in_(
                (InboxSubscription.COMMAND, InboxSubscription.EVIDENCE)
            ),
            row.source_context == cls._source,
            row.aggregate_type == cls._aggregate,
        )

    @classmethod
    def allowed(cls, subscription: InboxSubscription) -> Select[UUID]:
        row = InboxDeliveryModel
        message = InboxMessageModel
        barrier = InboxProcessingBarrierModel
        refusal = KafkaQuarantineModel

        broad = select(barrier.id).where(
            barrier.scope != BarrierScope.GUILD, ~barrier.awaiting_route
        )
        unresolved = select(barrier.id).where(barrier.awaiting_route)
        boundary = barrier.first_blocked_position
        position = message.payload["stream_position"].as_string().cast(Numeric(20, 0))

        progress = DirectoryProgressModel
        applied = (
            select(progress.applied_position)
            .where(progress.guild_id == row.queue_key)
            .correlate(row)
            .scalar_subquery()
        )
        prefix = func.coalesce(applied, Decimal(0))
        through = (
            prefix + Decimal(1) if subscription is InboxSubscription.COMMAND else prefix
        )

        blocked = (
            select(barrier.id)
            .join(refusal, refusal.id == barrier.quarantine_id)
            .where(
                barrier.scope == BarrierScope.GUILD,
                barrier.scope_key == row.queue_key,
                or_(
                    boundary.is_(None),
                    position.is_(None),
                    position > boundary,
                    and_(
                        position == boundary,
                        refusal.admitted_event_id.is_distinct_from(row.event_id),
                    ),
                ),
            )
            .correlate(row, message)
        )

        return (
            select(row.id)
            .join(message, message.event_id == row.event_id)
            .where(
                row.subscription == subscription,
                cls.directory(),
                ~broad.exists(),
                or_(~unresolved.exists(), position.between(Decimal(1), through)),
                ~blocked.exists(),
            )
        )


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InboxBarrierGuard:
    _session: AsyncSession

    async def acquire_existing(self, guild_id: str) -> int | None:
        progress = DirectoryProgressModel
        lock = (
            select(progress.barrier_revision)
            .where(progress.guild_id == guild_id)
            .with_for_update()
        )

        return await self._session.scalar(lock)

    async def acquire(self, guild_id: str) -> int:
        revision = await self.acquire_existing(guild_id)

        if revision is not None:
            return revision

        await self._session.execute(
            insert(DirectoryProgressModel)
            .values(guild_id=guild_id, applied_position=0)
            .on_conflict_do_nothing()
        )
        revision = await self.acquire_existing(guild_id)

        if revision is None:
            raise StaleBarrierRevisionException()

        return revision

    async def advance(self, guild_id: str, revision: int) -> None:
        progress = DirectoryProgressModel
        statement = (
            update(progress)
            .where(
                progress.guild_id == guild_id,
                progress.barrier_revision == revision,
            )
            .values(barrier_revision=revision + 1)
            .returning(progress.barrier_revision)
        )

        if await self._session.scalar(statement) != revision + 1:
            raise StaleBarrierRevisionException()
