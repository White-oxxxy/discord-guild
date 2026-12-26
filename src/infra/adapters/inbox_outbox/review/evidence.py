from dataclasses import dataclass, replace

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.event.member_evidence import MemberJoinTimeObservedDomainEvent
from src.domain.event_store.base import AggregateType, StreamKey
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.adapters.inbox_outbox.review.types import (
    BarrierReview,
    BarrierReviewReason,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    DirectoryObservation,
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.convertors.event_store import AggregateStreamModelConvertor
from src.infra.db.models.event_store import AggregateStreamModel, DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.policies.stream import StreamKeyPolicy


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SnapshotEvidenceCheck:
    _history: DomainEventModelMapper

    async def inspect(
        self, session: AsyncSession, review: BarrierReview, event: DirectoryObservation
    ) -> BarrierReview:
        history = DomainEventModel
        stream = AggregateStreamModel
        delivery = InboxDeliveryModel
        statement = (
            select(history, stream, delivery.processed_at)
            .select_from(history)
            .join(stream, stream.aggregate_id == history.aggregate_id)
            .outerjoin(delivery, delivery.id == review.evidence_id)
            .where(history.observation_id == event.observation_id)
            .limit(2)
            .execution_options(populate_existing=True)
        )
        rows = (await session.execute(statement)).all()

        if not rows:
            if review.evidence_id is not None:
                return replace(review, reason=BarrierReviewReason.MISSING_HISTORY)

            return review

        if (
            len(rows) != 1
            or review.evidence_id is None
            or not isinstance(event, GuildMemberObservedIntegrationEvent)
        ):
            return replace(review, reason=BarrierReviewReason.CONFLICT)

        stored, source, processed_at = rows[0]
        fact = self._history.from_orm(stored)
        key = StreamKey(
            aggregate_type=AggregateType.MEMBER_EVIDENCE,
            guild_id=event.guild_id,
            entity_id=event.user_id,
        )

        if (
            not isinstance(fact, MemberJoinTimeObservedDomainEvent)
            or source.aggregate_type != key.aggregate_type.value
            or source.stream_key != AggregateStreamModelConvertor.encode_key(key)
            or stored.aggregate_version != source.current_version
            or stored.recorded_at != processed_at
            or StreamKeyPolicy.for_event(fact) != key
        ):
            return replace(review, reason=BarrierReviewReason.CONFLICT)

        observation = fact.evidence.observation

        if (
            observation.key != fact.key
            or observation.observation_id != event.observation_id
            or observation.position != event.stream_position
            or observation.observed_at != event.observed_at
            or observation.source != event.source
            or observation.delivery != event.delivery
            or fact.evidence.joined_at != event.joined_at
        ):
            return replace(review, reason=BarrierReviewReason.CONFLICT)

        return replace(review, evidence_fact_id=stored.event_id)
