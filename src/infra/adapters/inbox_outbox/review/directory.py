from dataclasses import dataclass
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.adapters.barrier import InboxBarrierQuery
from src.infra.adapters.inbox_outbox.adapters.directory_proof import (
    DirectoryCommandProof,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.review.types import BarrierReviewReason
from src.infra.adapters.inbox_outbox.subscriptions import InboxSubscriptionPolicy
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    DirectoryObservation,
)
from src.infra.db.models.directory import DirectoryObservationModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.projections.directory import directory_payload_digest


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class DirectoryBarrierCheck:
    _session: AsyncSession
    _proof: DirectoryCommandProof

    async def verify(
        self,
        event: DirectoryObservation,
        command: InboxDeliveryModel,
        receipt: DirectoryObservationModel,
        *,
        bound_command_id: UUID | None,
    ) -> BarrierReviewReason:
        if command.processed_at is None:
            return BarrierReviewReason.INCOMPLETE_COMMAND

        if (
            event.aggregate_id != str(event.observation_id)
            or event.aggregate_version is not None
            or event.guild_id != receipt.guild_id
            or event.stream_position != receipt.stream_position
            or event.event_id != receipt.event_id
            or event.observation_id != receipt.observation_id
            or event.event_type != receipt.event_type
        ):
            return BarrierReviewReason.CONFLICT

        for identity in (bound_command_id, receipt.command_delivery_id):
            if identity is not None and identity != command.id:
                return BarrierReviewReason.CONFLICT

        if receipt.payload_sha256 is None:
            return BarrierReviewReason.MISSING_DIGEST

        if directory_payload_digest(event) != receipt.payload_sha256:
            return BarrierReviewReason.CONFLICT

        if not await self._evidence_applied(event, receipt.evidence_delivery_id):
            return BarrierReviewReason.INCOMPLETE_EVIDENCE

        if bound_command_id is not None or receipt.command_delivery_id is not None:
            return BarrierReviewReason.AUTOMATIC

        return await self._proof.check(event, processed_at=command.processed_at)

    async def _evidence_applied(
        self, event: DirectoryObservation, evidence_id: UUID | None
    ) -> bool:
        if not InboxSubscriptionPolicy.requires_evidence(event):
            return evidence_id is None

        if evidence_id is None:
            return False

        delivery = InboxDeliveryModel
        evidence = select(delivery.id).where(
            delivery.id == evidence_id,
            delivery.event_id == event.event_id,
            delivery.subscription == InboxSubscription.EVIDENCE,
            delivery.queue_key == event.guild_id,
            delivery.status == MessageStatus.PROCESSED,
            delivery.processed_at.is_not(None),
            delivery.event_created_at == event.accurate_at,
            InboxBarrierQuery.directory(),
        )

        return await self._session.scalar(evidence) is not None
