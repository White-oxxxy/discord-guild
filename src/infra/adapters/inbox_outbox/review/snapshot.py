from dataclasses import dataclass, replace

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import contains_eager

from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.adapters.inbox_outbox.adapters.barrier import InboxBarrierQuery
from src.infra.adapters.inbox_outbox.adapters.directory_proof import (
    DirectoryCommandProof,
)
from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.review.directory import DirectoryBarrierCheck
from src.infra.adapters.inbox_outbox.review.evidence import SnapshotEvidenceCheck
from src.infra.adapters.inbox_outbox.review.types import (
    BarrierReview,
    BarrierReviewReason,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    DirectoryObservation,
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.db.convertors.event_store import AggregateStreamModelConvertor
from src.infra.db.convertors.inbox import InboxMessageModelConvertor
from src.infra.db.models.directory import DirectoryObservationModel
from src.infra.db.models.event_store import AggregateStreamModel, DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SnapshotBarrierCheck:
    _events: InboxEventMapper
    _history: DomainEventModelMapper
    _directory: DirectoryBarrierCheck

    async def inspect(
        self,
        session: AsyncSession,
        review: BarrierReview,
        applied: DirectoryObservationModel,
        event: DirectoryObservation,
    ) -> BarrierReview:
        if (
            not isinstance(
                event,
                (
                    GuildMemberObservedIntegrationEvent,
                    GuildRoleObservedIntegrationEvent,
                ),
            )
            or event.action != "snapshot"
            or event.source != "reconciliation"
            or event.sync_id is None
        ):
            return review

        key = DirectoryCommandProof.primary_stream(event)

        if key is None or applied.entity_id != key.entity_id:
            return replace(review, reason=BarrierReviewReason.CONFLICT)

        stream = AggregateStreamModel
        history = DomainEventModel
        receipt = DirectoryObservationModel
        delivery = InboxDeliveryModel
        message = InboxMessageModel
        statement = (
            select(history, receipt, delivery)
            .select_from(stream)
            .join(history, history.aggregate_id == stream.aggregate_id)
            .join(receipt, receipt.observation_id == history.observation_id)
            .join(delivery, delivery.event_id == receipt.event_id)
            .join(delivery.message)
            .options(contains_eager(delivery.message))
            .where(
                stream.aggregate_type == key.aggregate_type.value,
                stream.stream_key == AggregateStreamModelConvertor.encode_key(key),
                history.aggregate_version == stream.current_version,
                receipt.guild_id == event.guild_id,
                delivery.subscription == InboxSubscription.COMMAND,
                delivery.source_context == message.source_context,
                delivery.aggregate_type == message.aggregate_type,
                delivery.event_created_at == message.event_created_at,
                delivery.queue_key == event.guild_id,
                InboxBarrierQuery.directory(),
            )
            .execution_options(populate_existing=True)
        )
        row = (await session.execute(statement)).one_or_none()

        if row is None:
            return review

        stored, previous, command = row

        if (
            not previous.command_applied
            or previous.entity_id != key.entity_id
            or previous.stream_position >= applied.stream_position
            or command.status != MessageStatus.PROCESSED
            or command.processed_at != stored.recorded_at
            or review.processed_at is None
            or stored.recorded_at >= review.processed_at
        ):
            return replace(review, reason=BarrierReviewReason.CONFLICT)

        original = self._events.to_event(
            InboxMessageModelConvertor.from_delivery(command)
        )
        fact = self._history.from_orm(stored)

        if (
            not isinstance(original, DirectoryObservation)
            or not DirectoryCommandProof.matches(original, fact, key)
            or not self._unchanged(original, event)
        ):
            return replace(review, reason=BarrierReviewReason.CONFLICT)

        reason = await self._directory.verify(
            original, command, previous, bound_command_id=None
        )

        if reason is not BarrierReviewReason.AUTOMATIC:
            return replace(review, reason=reason)

        snapshot = replace(
            review,
            reason=BarrierReviewReason.LEGACY_SNAPSHOT,
            original_event_id=original.event_id,
            original_command_id=command.id,
            fact_id=stored.event_id,
        )
        evidence = SnapshotEvidenceCheck(_history=self._history)

        return await evidence.inspect(session, snapshot, event)

    @staticmethod
    def _unchanged(original: DirectoryObservation, event: DirectoryObservation) -> bool:
        match original, event:
            case (
                GuildRoleObservedIntegrationEvent(),
                GuildRoleObservedIntegrationEvent(),
            ):
                return (
                    original.action != "delete"
                    and original.role_id == event.role_id
                    and original.name == event.name
                    and original.position == event.position
                )

            case (
                GuildMemberObservedIntegrationEvent(),
                GuildMemberObservedIntegrationEvent(),
            ):
                return (
                    original.action != "remove"
                    and original.user_id == event.user_id
                    and original.joined_at == event.joined_at
                    and original.roles == event.roles
                    and event.member_profile is None
                    and event.discord_profile is None
                )

            case _:
                return False
