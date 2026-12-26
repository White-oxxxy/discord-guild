import json
from dataclasses import dataclass, replace

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.event.coverage import GuildHistoryCoverageChangedDomainEvent
from src.domain.event_store.base import AggregateType, StreamKey
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.adapters.inbox_outbox.convertors.integration import (
    IntegrationEventMessageConvertor,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.review.types import (
    BarrierReview,
    BarrierReviewReason,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.adapters.observations.coverage.factory import CoverageCommandFactory
from src.infra.db.convertors.event_store import AggregateStreamModelConvertor
from src.infra.db.models.event_store import AggregateStreamModel, DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.policies.stream import StreamKeyPolicy


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CoverageBarrierCheck:
    _history: DomainEventModelMapper
    _factory: CoverageCommandFactory

    def matches(
        self,
        event: CollectionCoverageChangedIntegrationEvent,
        stored: DomainEventModel,
        stream_key: str,
    ) -> bool:
        fact = self._history.from_orm(stored)

        if not isinstance(fact, GuildHistoryCoverageChangedDomainEvent):
            return False

        command = self._factory.to_command(event)
        key = StreamKeyPolicy.for_event(fact)

        return (
            AggregateStreamModelConvertor.encode_key(key) == stream_key
            and fact.key.guild_id.value == command.guild_id
            and fact.key.family == command.family
            and fact.checkpoint == command.checkpoint
            and fact.gap == command.gap
        )

    async def inspect(
        self,
        session: AsyncSession,
        event: CollectionCoverageChangedIntegrationEvent,
        review: BarrierReview,
    ) -> BarrierReview:
        history = DomainEventModel
        stream = AggregateStreamModel
        statement = (
            select(
                history,
                stream.stream_key,
                stream.aggregate_type,
                stream.current_version,
            )
            .join(stream, stream.aggregate_id == history.aggregate_id)
            .where(history.observation_id == event.event_id)
            .limit(2)
            .execution_options(populate_existing=True)
        )
        rows = (await session.execute(statement)).all()

        if not rows:
            return await self._find_original(session, event, review)

        if len(rows) != 1:
            return replace(review, reason=BarrierReviewReason.CONFLICT)

        stored, stream_key, kind, version = rows[0]

        if (
            kind != AggregateType.GUILD_HISTORY_COVERAGE
            or stored.aggregate_version > version
            or stored.recorded_at != review.processed_at
            or not self.matches(event, stored, stream_key)
        ):
            return replace(review, reason=BarrierReviewReason.CONFLICT)

        return replace(
            review, reason=BarrierReviewReason.AUTOMATIC, fact_id=stored.event_id
        )

    async def _find_original(
        self,
        session: AsyncSession,
        event: CollectionCoverageChangedIntegrationEvent,
        review: BarrierReview,
    ) -> BarrierReview:
        command = self._factory.to_command(event)
        key = StreamKey(
            aggregate_type=AggregateType.GUILD_HISTORY_COVERAGE,
            guild_id=command.guild_id,
            entity_id=command.family.value,
        )
        stream_key = AggregateStreamModelConvertor.encode_key(key)
        history = DomainEventModel
        stream = AggregateStreamModel
        delivery = InboxDeliveryModel
        message = InboxMessageModel

        statement = (
            select(
                history,
                delivery.id,
                delivery.processed_at,
                stream.current_version,
                message.payload,
            )
            .select_from(stream)
            .join(history, history.aggregate_id == stream.aggregate_id)
            .join(message, message.event_id == history.observation_id)
            .join(delivery, delivery.event_id == message.event_id)
            .where(
                stream.aggregate_type == key.aggregate_type.value,
                stream.stream_key == stream_key,
                message.aggregate_id == event.aggregate_id,
                message.aggregate_version == event.aggregate_version,
                message.source_context == event.source_context,
                message.aggregate_type == event.aggregate_type,
                message.event_type == event.event_type,
                message.event_version == event.event_version,
                delivery.subscription == InboxSubscription.COMMAND,
                delivery.status == MessageStatus.PROCESSED,
                delivery.source_context == message.source_context,
                delivery.aggregate_type == message.aggregate_type,
                delivery.queue_key == message.aggregate_id,
                delivery.event_created_at == message.event_created_at,
            )
            .limit(2)
            .execution_options(populate_existing=True)
        )
        rows = (await session.execute(statement)).all()

        if not rows:
            return replace(review, reason=BarrierReviewReason.MISSING_HISTORY)

        if len(rows) != 1:
            return replace(review, reason=BarrierReviewReason.CONFLICT)

        stored, command_id, original_time, version, original_payload = rows[0]
        payload = IntegrationEventMessageConvertor.payload(event)

        if (
            stored.aggregate_version > version
            or stored.recorded_at != original_time
            or review.processed_at is None
            or stored.recorded_at >= review.processed_at
            or json.dumps(original_payload, sort_keys=True)
            != json.dumps(payload, sort_keys=True)
            or not self.matches(event, stored, stream_key)
        ):
            return replace(review, reason=BarrierReviewReason.CONFLICT)

        return replace(
            review,
            reason=BarrierReviewReason.DUPLICATE_CHECKPOINT,
            original_event_id=stored.observation_id,
            original_command_id=command_id,
            fact_id=stored.event_id,
        )
