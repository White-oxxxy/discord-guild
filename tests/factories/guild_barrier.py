from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

from sqlalchemy import Numeric, Select, and_, func, literal_column, or_, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from src.infra.adapters.inbox_outbox.adapters.candidate_reader import _heads
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.candidate_reader import CANDIDATE_BATCH_SIZE
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)


class Search(StrEnum):
    DIRECT = "direct"
    SPLIT = "split"
    SPLIT_PREFLIGHT = "split_preflight"
    PREFLIGHT = "preflight"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildBarrierProbe:
    session: AsyncSession
    projected: bool = False

    def _eligible(self, statement: Select, *, split: bool = True) -> Select:
        row = InboxDeliveryModel
        barrier = InboxProcessingBarrierModel
        refusal = KafkaQuarantineModel

        if self.projected:
            position = literal_column(
                "inbox_deliveries.stream_position", Numeric(20, 0)
            )
        else:
            statement = statement.join(
                InboxMessageModel, InboxMessageModel.event_id == row.event_id
            )
            position = (
                InboxMessageModel.payload["stream_position"]
                .as_string()
                .cast(Numeric(20, 0))
            )

        boundary = barrier.first_blocked_position
        conflict = and_(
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
        blocked = (
            select(barrier.id)
            .join(refusal, refusal.id == barrier.quarantine_id)
            .correlate(row, InboxMessageModel)
        )

        broad = barrier.scope != BarrierScope.GUILD
        if split:
            statement = statement.where(~select(barrier.id).where(broad).exists())
            blocked = blocked.where(barrier.scope == BarrierScope.GUILD, conflict)
        else:
            blocked = blocked.where(or_(broad, conflict))

        return statement.where(~blocked.exists())

    def page(
        self,
        subscription: InboxSubscription,
        *,
        filtered: bool,
        strategy: Search = Search.DIRECT,
    ) -> Select:
        row = InboxDeliveryModel
        statement = _heads(subscription, ()).element
        assert isinstance(statement, Select)
        statement = statement.where(
            row.source_context == "Collector",
            row.aggregate_type == "DiscordObservation",
        )

        if filtered:
            statement = self._eligible(
                statement, split=strategy in (Search.SPLIT, Search.SPLIT_PREFLIGHT)
            )

        heads = statement.subquery()
        return (
            select(heads.c.queue_key)
            .order_by(heads.c.event_created_at, heads.c.id)
            .limit(CANDIDATE_BATCH_SIZE)
        )

    async def candidates(
        self, subscription: InboxSubscription, strategy: Search
    ) -> list[str]:
        filtered = strategy in (Search.DIRECT, Search.SPLIT) or bool(
            await self.session.scalar(
                select(select(InboxProcessingBarrierModel.id).exists())
            )
        )
        page = self.page(subscription, filtered=filtered, strategy=strategy)
        return list(await self.session.scalars(page))

    async def claim(self, guild: str, subscription: InboxSubscription) -> UUID | None:
        row = InboxDeliveryModel
        head = select(row.id).where(
            row.source_context == "Collector",
            row.aggregate_type == "DiscordObservation",
            row.queue_key == guild,
            row.subscription == subscription,
            row.status.in_((MessageStatus.PENDING, MessageStatus.PROCESSING)),
        )
        identity = await self.session.scalar(
            self._eligible(head).order_by(row.event_created_at, row.id).limit(1)
        )
        if identity is None:
            return None

        prior = aliased(row)
        busy = select(prior.id).where(
            prior.subscription == row.subscription,
            prior.source_context == row.source_context,
            prior.aggregate_type == row.aggregate_type,
            prior.queue_key == row.queue_key,
            or_(
                prior.status == MessageStatus.PROCESSING,
                and_(
                    prior.status == MessageStatus.PENDING,
                    prior.next_attempt_at > func.now(),
                    tuple_(prior.event_created_at, prior.id)
                    <= tuple_(row.event_created_at, row.id),
                ),
            ),
        )

        claim = select(row.event_id).where(
            row.id == identity,
            row.status == MessageStatus.PENDING,
            ~busy.exists(),
        )
        return await self.session.scalar(
            self._eligible(claim).with_for_update(of=row, skip_locked=True)
        )
