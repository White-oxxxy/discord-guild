from dataclasses import dataclass
from typing import override

from sqlalchemy import and_, delete, select
from sqlalchemy.orm import contains_eager

from src.domain.event_store.base import AggregateType
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    InvalidQuarantineTransitionException,
    StaleQuarantineEntryException,
)
from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.quarantine import CoverageBarrierRelease
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierReleaseOutcome,
    BarrierScope,
    CoverageBarrierCandidate,
    QuarantineStatus,
)
from src.infra.adapters.inbox_outbox.review.coverage import CoverageBarrierCheck
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.adapters.observations.coverage.factory import CoverageCommandFactory
from src.infra.db.convertors.inbox import InboxMessageModelConvertor
from src.infra.db.models.event_store import AggregateStreamModel, DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)
from src.infra.db.session import WriteSession


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SQLAlchemyCoverageBarrierAdapter(CoverageBarrierRelease):
    _session: WriteSession
    _events: InboxEventMapper
    _history: DomainEventModelMapper
    _factory: CoverageCommandFactory

    @override
    async def release(
        self, candidate: CoverageBarrierCandidate
    ) -> BarrierReleaseOutcome:
        decision = candidate.decision

        if (
            decision.status is not QuarantineStatus.ADMITTED
            or decision.admitted_event_id is None
        ):
            raise InvalidQuarantineTransitionException()

        barrier = InboxProcessingBarrierModel
        refusal = KafkaQuarantineModel

        pending = and_(
            barrier.id == candidate.barrier_id,
            barrier.quarantine_id == decision.id,
            barrier.scope == BarrierScope.PARTITION,
            barrier.awaiting_route,
        )
        target = select(select(barrier.id).where(pending).exists()).where(
            refusal.id == decision.id,
            refusal.version == decision.version,
            refusal.status == QuarantineStatus.ADMITTED,
            refusal.admitted_event_id == decision.admitted_event_id,
        )
        active = await self._session.scalar(target)

        if active is None:
            raise StaleQuarantineEntryException()

        if not active:
            return BarrierReleaseOutcome.ABSENT

        if not await self._applied(candidate):
            return BarrierReleaseOutcome.UNCONFIRMED

        removal = delete(barrier).where(pending).returning(barrier.id)

        if await self._session.scalar(removal) is None:
            return BarrierReleaseOutcome.ABSENT

        return BarrierReleaseOutcome.RELEASED

    async def _applied(self, candidate: CoverageBarrierCandidate) -> bool:
        delivery = InboxDeliveryModel
        message = InboxMessageModel
        history = DomainEventModel
        stream = AggregateStreamModel

        statement = (
            select(delivery, history, stream.stream_key)
            .select_from(delivery)
            .join(delivery.message)
            .options(contains_eager(delivery.message))
            .join(history, history.observation_id == delivery.event_id)
            .join(stream, stream.aggregate_id == history.aggregate_id)
            .where(
                delivery.id == candidate.command_id,
                delivery.event_id == candidate.decision.admitted_event_id,
                delivery.subscription == InboxSubscription.COMMAND,
                delivery.status == MessageStatus.PROCESSED,
                delivery.processed_at.is_not(None),
                delivery.source_context == message.source_context,
                delivery.aggregate_type == message.aggregate_type,
                delivery.queue_key == message.aggregate_id,
                delivery.event_created_at == message.event_created_at,
                stream.aggregate_type == AggregateType.GUILD_HISTORY_COVERAGE.value,
                history.aggregate_version <= stream.current_version,
            )
            .execution_options(populate_existing=True)
            .limit(2)
        )
        rows = (await self._session.execute(statement)).all()

        if len(rows) != 1:
            return False

        received, stored, stream_key = rows[0]

        if received.processed_at != stored.recorded_at:
            return False

        event = self._events.to_event(
            InboxMessageModelConvertor.from_delivery(received)
        )

        if not isinstance(event, CollectionCoverageChangedIntegrationEvent):
            return False

        check = CoverageBarrierCheck(_history=self._history, _factory=self._factory)

        return check.matches(event, stored, stream_key)
