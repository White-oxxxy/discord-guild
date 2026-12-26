import hashlib
import json
from dataclasses import dataclass, replace
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import contains_eager

from src.domain.exception import DomainException
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.adapters.inbox_outbox.adapters.directory_proof import (
    DirectoryCommandProof,
)
from src.infra.adapters.inbox_outbox.exception.convertor import ConvertorException
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope, QuarantineStatus
from src.infra.adapters.inbox_outbox.review.coverage import CoverageBarrierCheck
from src.infra.adapters.inbox_outbox.review.directory import DirectoryBarrierCheck
from src.infra.adapters.inbox_outbox.review.snapshot import SnapshotBarrierCheck
from src.infra.adapters.inbox_outbox.review.types import (
    BarrierReview,
    BarrierReviewReason,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    DirectoryObservation,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.adapters.observations.coverage.factory import CoverageCommandFactory
from src.infra.db.convertors.inbox import InboxMessageModelConvertor
from src.infra.db.exception import ModelConversionException
from src.infra.db.models.directory import (
    DirectoryObservationModel,
    DirectoryProgressModel,
)
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
    review_quarantine,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class BarrierInspector:
    _events: InboxEventMapper
    _history: DomainEventModelMapper
    _factory: CoverageCommandFactory

    async def inspect(
        self, session: AsyncSession, barrier_id: UUID
    ) -> BarrierReview | None:
        barrier = InboxProcessingBarrierModel
        refusal = review_quarantine.c
        statement = (
            select(barrier, refusal.version, refusal.status, refusal.admitted_event_id)
            .join(review_quarantine, refusal.id == barrier.quarantine_id)
            .where(barrier.id == barrier_id)
            .execution_options(populate_existing=True)
        )
        row = (await session.execute(statement)).one_or_none()

        if row is None:
            return None

        target, version, status, event_id = row
        position = target.first_blocked_position
        review = BarrierReview(
            barrier_id=target.id,
            quarantine_id=target.quarantine_id,
            quarantine_version=version,
            scope=target.scope,
            guild_id=target.scope_key or None,
            stream_position=int(position) if position is not None else None,
            event_id=event_id,
            reason=BarrierReviewReason.NOT_ADMITTED,
        )

        if status != QuarantineStatus.ADMITTED or event_id is None:
            return review

        if target.scope == BarrierScope.GUILD and position is None:
            return replace(review, reason=BarrierReviewReason.UNKNOWN_POSITION)

        if target.scope != BarrierScope.GUILD and not (
            target.scope == BarrierScope.PARTITION and target.awaiting_route
        ):
            return replace(review, reason=BarrierReviewReason.EXPLICIT_HOLD)

        return await self._inspect_command(session, target, review, event_id)

    @staticmethod
    def _digest(message: InboxMessageModel) -> str:
        content = (
            message.source_context,
            message.event_type,
            message.event_version,
            message.aggregate_type,
            message.aggregate_id,
            message.aggregate_version,
            message.event_created_at.isoformat(),
            message.payload,
        )
        document = json.dumps(
            content, sort_keys=True, separators=(",", ":"), allow_nan=False
        )

        return hashlib.sha256(document.encode()).hexdigest()

    async def _inspect_command(
        self,
        session: AsyncSession,
        target: InboxProcessingBarrierModel,
        review: BarrierReview,
        event_id: UUID,
    ) -> BarrierReview:
        delivery = InboxDeliveryModel
        lookup = (
            select(delivery)
            .join(delivery.message)
            .options(contains_eager(delivery.message))
            .where(
                delivery.event_id == event_id,
                delivery.subscription == InboxSubscription.COMMAND,
            )
            .execution_options(populate_existing=True)
        )
        command = await session.scalar(lookup)

        if command is None:
            return replace(review, reason=BarrierReviewReason.MISSING_COMMAND)

        review = replace(
            review, command_id=command.id, processed_at=command.processed_at
        )

        if command.status != MessageStatus.PROCESSED or command.processed_at is None:
            return replace(review, reason=BarrierReviewReason.INCOMPLETE_COMMAND)

        message = command.message

        if (
            command.source_context != "Collector"
            or command.source_context != message.source_context
            or command.aggregate_type != message.aggregate_type
            or command.event_created_at != message.event_created_at
        ):
            return replace(review, reason=BarrierReviewReason.CONFLICT)

        try:
            event = self._events.to_event(
                InboxMessageModelConvertor.from_delivery(command)
            )
            review = replace(review, message_sha256=self._digest(message))

            if (
                isinstance(event, DirectoryObservation)
                and target.scope == BarrierScope.GUILD
            ):
                return await self._directory(session, review, target, command, event)

            if (
                isinstance(event, CollectionCoverageChangedIntegrationEvent)
                and target.scope == BarrierScope.PARTITION
                and command.queue_key == event.aggregate_id
            ):
                check = CoverageBarrierCheck(
                    _history=self._history, _factory=self._factory
                )
                review = replace(
                    review,
                    guild_id=event.guild_id,
                    stream_position=event.stream_position,
                )

                return await check.inspect(session, event, review)

        except (
            DomainException,
            ConvertorException,
            InboxMessageRejectedException,
            ModelConversionException,
        ):
            return replace(review, reason=BarrierReviewReason.UNREADABLE)

        return replace(review, reason=BarrierReviewReason.CONFLICT)

    async def _directory(
        self,
        session: AsyncSession,
        review: BarrierReview,
        target: InboxProcessingBarrierModel,
        command: InboxDeliveryModel,
        event: DirectoryObservation,
    ) -> BarrierReview:
        if (
            command.aggregate_type != "DiscordObservation"
            or command.queue_key != target.scope_key
            or event.guild_id != target.scope_key
            or event.stream_position != target.first_blocked_position
        ):
            return replace(review, reason=BarrierReviewReason.CONFLICT)

        receipt = DirectoryObservationModel
        progress = DirectoryProgressModel
        statement = (
            select(receipt, progress.applied_position)
            .outerjoin(progress, progress.guild_id == receipt.guild_id)
            .where(
                receipt.guild_id == target.scope_key,
                receipt.stream_position == target.first_blocked_position,
            )
            .execution_options(populate_existing=True)
        )
        row = (await session.execute(statement)).one_or_none()

        if row is None:
            return replace(review, reason=BarrierReviewReason.MISSING_RECEIPT)

        applied, through = row
        review = replace(review, evidence_id=applied.evidence_delivery_id)

        if (
            not applied.command_applied
            or through is None
            or through < event.stream_position
        ):
            return replace(review, reason=BarrierReviewReason.POSITION_GAP)

        check = DirectoryBarrierCheck(
            _session=session,
            _proof=DirectoryCommandProof(_session=session, _history=self._history),
        )
        reason = await check.verify(
            event, command, applied, bound_command_id=target.command_delivery_id
        )

        review = replace(review, reason=reason)

        if reason != BarrierReviewReason.MISSING_HISTORY:
            return review

        snapshot = SnapshotBarrierCheck(
            _events=self._events, _history=self._history, _directory=check
        )

        return await snapshot.inspect(session, review, applied, event)
