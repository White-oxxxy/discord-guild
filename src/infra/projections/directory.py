import hashlib
import json
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum, auto
from uuid import UUID

from sqlalchemy import literal, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.selectable import ScalarSelect

from src.infra.adapters.inbox_outbox.convertors.integration import (
    IntegrationEventMessageConvertor,
)
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.subscriptions import InboxSubscriptionPolicy
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    DirectoryObservation,
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.db.models.directory import (
    DirectoryObservationModel,
    DirectoryProgressModel,
)
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel


def directory_payload_digest(event: DirectoryObservation) -> str:
    payload = IntegrationEventMessageConvertor.payload(event)
    data = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)

    return hashlib.sha256(data.encode()).hexdigest()


class DirectoryDelivery(Enum):
    FIRST = auto()
    SECOND = auto()
    DUPLICATE = auto()


@dataclass(
    slots=True,
    kw_only=True,
)
class DirectoryPositionProjection:
    _session: AsyncSession

    @staticmethod
    def _command_delivery(event: DirectoryObservation) -> ScalarSelect[UUID]:
        delivery = InboxDeliveryModel

        return (
            select(delivery.id)
            .where(
                delivery.event_id == event.event_id,
                delivery.subscription == InboxSubscription.COMMAND,
                delivery.queue_key == event.guild_id,
                delivery.source_context == event.source_context,
                delivery.aggregate_type == event.aggregate_type,
                delivery.status == MessageStatus.PROCESSING,
            )
            .scalar_subquery()
        )

    @staticmethod
    def _evidence_delivery(event: DirectoryObservation) -> ScalarSelect[UUID]:
        return (
            select(InboxDeliveryModel.id)
            .where(
                InboxDeliveryModel.event_id == event.event_id,
                InboxDeliveryModel.subscription == InboxSubscription.EVIDENCE,
            )
            .scalar_subquery()
        )

    @staticmethod
    def _validate_identity(event: DirectoryObservation) -> None:
        if (
            not isinstance(event.observation_id, UUID)
            or not isinstance(event.guild_id, str)
            or type(event.stream_position) is not int
            or not 0 < event.stream_position < 2**64
        ):
            raise InboxMessageRejectedException(event_id=event.event_id)

    async def reserve_evidence(
        self, event: GuildMemberObservedIntegrationEvent
    ) -> DirectoryDelivery:
        self._validate_identity(event)

        if await self._insert(event, command_applied=False):
            return DirectoryDelivery.FIRST

        return await self.delivery_order(event, subscription=InboxSubscription.EVIDENCE)

    async def delivery_order(
        self,
        event: DirectoryObservation,
        *,
        subscription: InboxSubscription = InboxSubscription.COMMAND,
    ) -> DirectoryDelivery:
        self._validate_identity(event)

        receipt = DirectoryObservationModel
        same_observation = (receipt.guild_id == event.guild_id) & (
            receipt.observation_id == event.observation_id
        )
        same_position = (receipt.guild_id == event.guild_id) & (
            receipt.stream_position == Decimal(event.stream_position)
        )
        original_delivery = (
            receipt.evidence_delivery_id == self._evidence_delivery(event)
            if subscription is InboxSubscription.EVIDENCE
            else literal(False)
        )
        statement = select(
            receipt.event_type,
            receipt.event_id,
            receipt.payload_sha256,
            receipt.command_applied,
            original_delivery.label("original_delivery"),
        ).where(same_observation | same_position | (receipt.event_id == event.event_id))
        matches = (await self._session.execute(statement)).all()

        if not matches:
            return DirectoryDelivery.FIRST

        if len(matches) != 1 or matches[0].event_type != event.event_type:
            raise InboxMessageRejectedException(event_id=event.event_id)

        previous = matches[0]

        if previous.payload_sha256 is None:
            inbox = InboxMessageModel
            payload = await self._session.scalar(
                select(inbox.payload)
                .join(InboxDeliveryModel)
                .where(
                    inbox.event_id == previous.event_id,
                    InboxDeliveryModel.subscription == InboxSubscription.COMMAND,
                    InboxDeliveryModel.status == MessageStatus.PROCESSED,
                    inbox.event_type == event.event_type,
                )
            )
            if payload != IntegrationEventMessageConvertor.payload(event):
                raise InboxMessageRejectedException(event_id=event.event_id)

        elif previous.payload_sha256 != directory_payload_digest(event):
            raise InboxMessageRejectedException(event_id=event.event_id)

        if subscription is InboxSubscription.EVIDENCE:
            if previous.command_applied and previous.original_delivery:
                return DirectoryDelivery.SECOND

            return DirectoryDelivery.DUPLICATE

        if previous.command_applied:
            return DirectoryDelivery.DUPLICATE

        return DirectoryDelivery.SECOND

    async def _insert(
        self, event: DirectoryObservation, *, command_applied: bool
    ) -> bool:
        match event:
            case GuildMemberObservedIntegrationEvent():
                entity_id = event.user_id

            case GuildRoleObservedIntegrationEvent():
                entity_id = event.role_id

            case _:
                entity_id = None

        receipt = DirectoryObservationModel
        position = Decimal(event.stream_position)

        statement = (
            insert(receipt)
            .values(
                guild_id=event.guild_id,
                stream_position=position,
                observation_id=event.observation_id,
                event_id=event.event_id,
                event_type=event.event_type,
                entity_id=entity_id,
                command_applied=command_applied,
                command_delivery_id=(
                    self._command_delivery(event) if command_applied else None
                ),
                payload_sha256=directory_payload_digest(event),
                evidence_delivery_id=(
                    self._evidence_delivery(event)
                    if InboxSubscriptionPolicy.requires_evidence(event)
                    else None
                ),
            )
            .on_conflict_do_nothing()
            .returning(receipt.observation_id)
        )

        return await self._session.scalar(statement) is not None

    async def apply(self, event: DirectoryObservation) -> int | None:
        position = Decimal(event.stream_position)

        if not await self._insert(event, command_applied=True):
            receipt = DirectoryObservationModel
            statement = (
                update(receipt)
                .where(
                    receipt.guild_id == event.guild_id,
                    receipt.stream_position == position,
                    receipt.observation_id == event.observation_id,
                    receipt.event_type == event.event_type,
                    receipt.payload_sha256 == directory_payload_digest(event),
                    receipt.command_applied.is_(False),
                )
                .values(
                    command_applied=True,
                    command_delivery_id=self._command_delivery(event),
                    event_id=event.event_id,
                )
                .returning(receipt.observation_id)
            )

            if await self._session.scalar(statement) is None:
                raise InboxMessageRejectedException(event_id=event.event_id)

        return await self._advance(event.guild_id, position)

    async def _advance(self, guild_id: str, position: Decimal) -> int | None:
        progress = DirectoryProgressModel
        await self._session.execute(
            insert(progress)
            .values(guild_id=guild_id, applied_position=0)
            .on_conflict_do_nothing()
        )
        current = await self._session.scalar(
            select(progress.applied_position)
            .where(progress.guild_id == guild_id)
            .with_for_update()
        )

        if current is None or position != current + 1:
            return None

        through = await self._contiguous_end(guild_id, position)

        await self._session.execute(
            update(progress)
            .where(progress.guild_id == guild_id)
            .values(applied_position=through)
        )

        return int(through)

    async def _contiguous_end(self, guild_id: str, position: Decimal) -> Decimal:
        receipt = DirectoryObservationModel
        batch_size = 512

        while True:
            statement = (
                select(receipt.stream_position)
                .where(
                    receipt.command_applied,
                    receipt.guild_id == guild_id,
                    receipt.stream_position > position,
                )
                .order_by(receipt.stream_position)
                .limit(batch_size)
            )
            following = (await self._session.scalars(statement)).all()

            for candidate in following:
                if candidate != position + 1:
                    return position

                position = candidate

            if len(following) < batch_size:
                return position
