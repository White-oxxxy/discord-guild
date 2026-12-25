from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from typing import override
from uuid import UUID

from sqlalchemy import Select, Subquery, and_, or_, select

from src.infra.adapters.inbox_outbox.adapters.candidate_reader import _heads
from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.candidate import InboxCandidate
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.barrier_guard import Guard, acquire, finish
from tests.factories.guild_barrier import GuildBarrierProbe


@dataclass
class BarrierInboxAdapter(SQLAlchemyInboxAdapter):
    _revisions: dict[str, int] = field(default_factory=dict, init=False)

    @override
    def reset_selection(self) -> None:
        super().reset_selection()
        self._revisions.clear()

    @override
    async def _claim_by_id(
        self, identity: UUID, subscription: InboxSubscription
    ) -> BaseIntegrationEvent | None:
        row = InboxDeliveryModel
        guild = await self._session.scalar(
            select(row.queue_key).where(
                row.id == identity,
                row.subscription == subscription,
                row.source_context == "Collector",
                row.aggregate_type == "DiscordObservation",
            )
        )
        if guild is None:
            return await super()._claim_by_id(identity, subscription)

        return await self._claim_guild(guild, subscription)

    async def _claim_guild(
        self, guild: str, subscription: InboxSubscription
    ) -> BaseIntegrationEvent | None:
        row = InboxDeliveryModel
        probe = GuildBarrierProbe(session=self._session)
        event_id = await probe.claim(guild, subscription)
        if event_id is None:
            return None

        revisions = await acquire(self._session, Guard.LOCK, guild)
        selected = select(row).where(
            row.event_id == event_id,
            row.subscription == subscription,
            row.queue_key == guild,
            row.status == MessageStatus.PENDING,
        )
        delivery = await self._session.scalar(probe.eligible(selected))
        if delivery is None:
            return None

        self._revisions = revisions
        return await self._process_delivery(delivery)

    @override
    async def _finish(
        self,
        event_id: UUID,
        subscription: InboxSubscription,
        status: MessageStatus,
        retry_key: str | None = None,
    ) -> None:
        await super()._finish(event_id, subscription, status, retry_key)
        await finish(self._session, Guard.LOCK, self._revisions, advance=False)


class CandidateKeyInboxAdapter(BarrierInboxAdapter):
    @override
    async def claim(self, candidate: InboxCandidate) -> BaseIntegrationEvent | None:
        if (
            candidate.source_context != "Collector"
            or candidate.aggregate_type != "DiscordObservation"
        ):
            return await super().claim(candidate)

        self.reset_selection()
        return await self._claim_guild(candidate.queue_key, candidate.subscription)


def barrier_processor(
    processor: InboxProcessor, *, candidate_key: bool = False
) -> InboxProcessor:
    inbox = processor._inbox
    assert isinstance(inbox, SQLAlchemyInboxAdapter)
    adapter = CandidateKeyInboxAdapter if candidate_key else BarrierInboxAdapter
    guarded = adapter(
        inbox._session, inbox._model_message_convertor, inbox._events, inbox._reader
    )
    return replace(processor, _inbox=guarded)


def filtered_heads(
    probe: GuildBarrierProbe,
    subscription: InboxSubscription,
    excluded: Sequence[InboxCandidate],
) -> Subquery:
    row = InboxDeliveryModel
    directory = and_(
        row.source_context == "Collector",
        row.aggregate_type == "DiscordObservation",
    )
    allowed = probe.eligible(
        select(row.id).where(directory, row.subscription == subscription)
    )
    heads = _heads(subscription, excluded).element
    assert isinstance(heads, Select)
    return heads.where(or_(~directory, row.id.in_(allowed))).subquery()
