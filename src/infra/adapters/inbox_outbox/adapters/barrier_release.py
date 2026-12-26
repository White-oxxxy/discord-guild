from dataclasses import dataclass
from decimal import Decimal
from uuid import UUID

from sqlalchemy import and_, delete, select, update
from sqlalchemy.orm import contains_eager

from src.infra.adapters.inbox_outbox.adapters.barrier import (
    InboxBarrierGuard,
    InboxBarrierQuery,
)
from src.infra.adapters.inbox_outbox.adapters.directory_proof import (
    DirectoryCommandProof,
)
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    InvalidQuarantineTransitionException,
    StaleQuarantineEntryException,
)
from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierReleaseOutcome,
    BarrierScope,
    QuarantineDecision,
    QuarantineStatus,
)
from src.infra.adapters.inbox_outbox.review.directory import DirectoryBarrierCheck
from src.infra.adapters.inbox_outbox.review.types import BarrierReviewReason
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    DirectoryObservation,
)
from src.infra.db.convertors.inbox import InboxMessageModelConvertor
from src.infra.db.models.directory import (
    DirectoryObservationModel,
    DirectoryProgressModel,
)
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
class GuildBarrierRelease:
    _session: WriteSession
    _events: InboxEventMapper
    _proof: DirectoryCommandProof

    async def resolve_route(
        self, quarantine_id: UUID, event: DirectoryObservation
    ) -> None:
        barrier = InboxProcessingBarrierModel
        pending = select(barrier.id).where(
            barrier.quarantine_id == quarantine_id,
            barrier.scope == BarrierScope.PARTITION,
            barrier.awaiting_route,
        )
        identity = await self._session.scalar(pending)

        if identity is None:
            return

        guard = InboxBarrierGuard(_session=self._session)
        revision = await guard.acquire(event.guild_id)

        statement = (
            update(barrier)
            .where(barrier.id == identity, barrier.awaiting_route)
            .values(
                scope=BarrierScope.GUILD,
                scope_key=event.guild_id,
                first_blocked_position=Decimal(event.stream_position),
                awaiting_route=False,
            )
            .returning(barrier.id)
            .execution_options(synchronize_session=False)
        )

        if await self._session.scalar(statement) is None:
            raise StaleQuarantineEntryException()

        await guard.advance(event.guild_id, revision)

    async def bind(
        self, quarantine_id: UUID, event: DirectoryObservation, command_id: UUID
    ) -> None:
        barrier = InboxProcessingBarrierModel
        receipt = DirectoryObservationModel
        position = Decimal(event.stream_position)

        previous = select(receipt.event_id).where(
            receipt.guild_id == event.guild_id,
            receipt.stream_position == position,
        )

        await self._session.execute(
            update(barrier)
            .where(
                barrier.quarantine_id == quarantine_id,
                barrier.scope == BarrierScope.GUILD,
                barrier.scope_key == event.guild_id,
                barrier.first_blocked_position == position,
                barrier.command_delivery_id.is_(None),
                ~previous.exists(),
            )
            .values(command_delivery_id=command_id)
            .execution_options(synchronize_session=False)
        )

    async def release(
        self,
        entry: QuarantineDecision,
        *,
        guild_id: str,
        expected_command_id: UUID | None,
    ) -> BarrierReleaseOutcome:
        if (
            entry.status is not QuarantineStatus.ADMITTED
            or entry.admitted_event_id is None
        ):
            raise InvalidQuarantineTransitionException()

        refusal = KafkaQuarantineModel
        barrier = InboxProcessingBarrierModel
        target = (
            select(
                barrier.id, barrier.first_blocked_position, barrier.command_delivery_id
            )
            .select_from(refusal)
            .outerjoin(
                barrier,
                and_(
                    barrier.quarantine_id == refusal.id,
                    barrier.scope == BarrierScope.GUILD,
                    barrier.scope_key == guild_id,
                ),
            )
            .where(
                refusal.id == entry.id,
                refusal.version == entry.version,
                refusal.status == QuarantineStatus.ADMITTED,
                refusal.admitted_event_id == entry.admitted_event_id,
            )
        )
        active = (await self._session.execute(target)).one_or_none()

        if active is None:
            raise StaleQuarantineEntryException()

        if active.id is None:
            return BarrierReleaseOutcome.ABSENT

        if active.first_blocked_position is None:
            return BarrierReleaseOutcome.UNCONFIRMED

        guard = InboxBarrierGuard(_session=self._session)
        revision = await guard.acquire(guild_id)

        if not await self._applied(
            guild_id=guild_id,
            position=active.first_blocked_position,
            event_id=entry.admitted_event_id,
            bound_command_id=active.command_delivery_id,
            expected_command_id=expected_command_id,
        ):
            return BarrierReleaseOutcome.UNCONFIRMED

        removal = (
            delete(barrier)
            .where(
                barrier.id == active.id,
                barrier.quarantine_id == entry.id,
                barrier.command_delivery_id.is_not_distinct_from(
                    active.command_delivery_id
                ),
            )
            .returning(barrier.id)
        )

        if await self._session.scalar(removal) is None:
            return BarrierReleaseOutcome.ABSENT

        await guard.advance(guild_id, revision)

        return BarrierReleaseOutcome.RELEASED

    async def _applied(
        self,
        *,
        guild_id: str,
        position: Decimal,
        event_id: UUID,
        bound_command_id: UUID | None,
        expected_command_id: UUID | None,
    ) -> bool:
        delivery = InboxDeliveryModel
        message = InboxMessageModel
        receipt = DirectoryObservationModel
        progress = DirectoryProgressModel

        statement = (
            select(delivery, receipt)
            .select_from(delivery)
            .join(delivery.message)
            .options(contains_eager(delivery.message))
            .join(receipt, receipt.event_id == delivery.event_id)
            .join(progress, progress.guild_id == receipt.guild_id)
            .where(
                delivery.event_id == event_id,
                delivery.queue_key == guild_id,
                delivery.subscription == InboxSubscription.COMMAND,
                delivery.status == MessageStatus.PROCESSED,
                delivery.source_context == message.source_context,
                delivery.aggregate_type == message.aggregate_type,
                delivery.event_created_at == message.event_created_at,
                InboxBarrierQuery.directory(),
                receipt.guild_id == guild_id,
                receipt.stream_position == position,
                receipt.command_applied,
                progress.applied_position >= position,
            )
            .execution_options(populate_existing=True)
        )

        if expected_command_id is not None:
            statement = statement.where(delivery.id == expected_command_id)

        result = (await self._session.execute(statement)).one_or_none()

        if result is None:
            return False

        command, applied = result
        event = self._events.to_event(InboxMessageModelConvertor.from_delivery(command))

        if not isinstance(event, DirectoryObservation):
            return False

        check = DirectoryBarrierCheck(_session=self._session, _proof=self._proof)
        reason = await check.verify(
            event, command, applied, bound_command_id=bound_command_id
        )

        return reason is BarrierReviewReason.AUTOMATIC
