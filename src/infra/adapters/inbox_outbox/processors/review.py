from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

from sqlalchemy import Select, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.exception.convertor import ConvertorException
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.convertors.inbox import InboxMessageModelConvertor
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel


class ReviewDecision(StrEnum):
    READY = "ready"
    WAITING = "waiting"
    AMBIGUOUS = "ambiguous"
    UNRESOLVED = "unresolved"
    INVALID = "invalid"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReviewedCommand:
    id: UUID
    event_id: UUID
    decision: ReviewDecision
    retry_key: str | None = None


@dataclass(
    slots=True,
    kw_only=True,
)
class RejectedCommandReview:
    _session: AsyncSession
    _inbox: Inbox
    _events: InboxEventMapper
    _handler: DirectoryObservationHandler
    _retry: TransactionRetry

    @staticmethod
    def _candidates(guild_id: str) -> Select[InboxDeliveryModel]:
        row = InboxDeliveryModel

        return (
            select(row)
            .join(row.message)
            .where(
                row.subscription == InboxSubscription.COMMAND,
                row.status == MessageStatus.FAILED,
                row.retry_key.is_(None),
                row.source_context == "Collector",
                InboxMessageModel.event_type.in_(
                    ("guild.member.observed", "collection.coverage.changed")
                ),
                InboxMessageModel.payload["guild_id"].as_string() == guild_id,
            )
        )

    async def preview(
        self,
        guild_id: str,
        *,
        after: UUID | None = None,
    ) -> list[ReviewedCommand]:
        async def read() -> list[ReviewedCommand]:
            async with self._session.begin():
                statement = self._candidates(guild_id)
                if after is not None:
                    statement = statement.where(InboxDeliveryModel.id > after)

                page = statement.order_by(InboxDeliveryModel.id).limit(50)
                rows = (await self._session.scalars(page)).all()

                return [await self._review(row) for row in rows]

        return await self._retry.run(read)

    async def apply(self, guild_id: str, event_id: UUID) -> ReviewedCommand | None:
        async def write() -> ReviewedCommand | None:
            async with self._session.begin():
                statement = self._candidates(guild_id).where(
                    InboxDeliveryModel.event_id == event_id
                )
                row = await self._session.scalar(statement.with_for_update())

                if row is None:
                    return None

                result = await self._review(row)

                if result.decision == ReviewDecision.READY:
                    await self._inbox.requeue_failed(
                        event_id, subscription=InboxSubscription.COMMAND
                    )

                elif result.decision == ReviewDecision.WAITING:
                    row.retry_key = result.retry_key

                return result

        return await self._retry.run(write)

    async def _review(self, row: InboxDeliveryModel) -> ReviewedCommand:
        key = None

        try:
            event = self._events.to_event(InboxMessageModelConvertor.from_delivery(row))
        except ConvertorException:
            return ReviewedCommand(
                id=row.id, event_id=row.event_id, decision=ReviewDecision.INVALID
            )

        try:
            async with self._session.begin_nested() as probe:
                await self._handler.handle(event)
                await probe.rollback()

            decision = ReviewDecision.READY

        except InboxMessageRejectedException as error:
            if error.event_id != row.event_id:
                raise

            key = error.retry_key
            decision = ReviewDecision.WAITING if key else ReviewDecision.UNRESOLVED

        if decision != ReviewDecision.UNRESOLVED:
            other = InboxDeliveryModel
            conflict = (
                select(other.id)
                .join(other.message)
                .where(
                    other.subscription == row.subscription,
                    other.id != row.id,
                    other.status.in_(
                        (
                            MessageStatus.PENDING,
                            MessageStatus.PROCESSING,
                            MessageStatus.FAILED,
                        )
                    ),
                    InboxMessageModel.payload["guild_id"].as_string()
                    == row.message.payload["guild_id"],
                )
            )

            if isinstance(event, CollectionCoverageChangedIntegrationEvent):
                conflict = conflict.where(
                    InboxMessageModel.event_type == row.message.event_type,
                    InboxMessageModel.aggregate_version == event.aggregate_version,
                    InboxMessageModel.payload["activity_family"].as_string()
                    == event.activity_family,
                )
            else:
                conflict = conflict.where(
                    other.aggregate_type == "DiscordObservation",
                    InboxMessageModel.payload["stream_position"].as_string()
                    == str(row.message.payload["stream_position"]),
                )

            if await self._session.scalar(select(conflict.exists())):
                decision = ReviewDecision.AMBIGUOUS
                key = None

        return ReviewedCommand(
            id=row.id, event_id=row.event_id, decision=decision, retry_key=key
        )
