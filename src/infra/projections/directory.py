from dataclasses import dataclass
from decimal import Decimal
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.convertors.integration import (
    IntegrationEventMessageConvertor,
)
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    DirectoryObservation,
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.db.models.directory import (
    DirectoryObservationModel,
    DirectoryProgressModel,
)
from src.infra.db.models.inbox import InboxMessageModel


@dataclass(
    slots=True,
    kw_only=True,
)
class DirectoryPositionProjection:
    _session: AsyncSession

    async def already_applied(self, event: DirectoryObservation) -> bool:
        if not isinstance(event.observation_id, UUID) or not isinstance(
            event.guild_id, str
        ):
            raise InboxMessageRejectedException(event_id=event.event_id)

        receipt = DirectoryObservationModel
        inbox = InboxMessageModel
        statement = (
            select(receipt.event_type, inbox.payload)
            .outerjoin(
                inbox,
                (inbox.event_id == receipt.event_id)
                & (inbox.subscription == InboxSubscription.COMMAND),
            )
            .where(
                receipt.guild_id == event.guild_id,
                receipt.observation_id == event.observation_id,
            )
        )
        previous = (await self._session.execute(statement)).one_or_none()

        if previous is None:
            return False

        if (
            previous.event_type != event.event_type
            or previous.payload != IntegrationEventMessageConvertor.payload(event)
        ):
            raise InboxMessageRejectedException(event_id=event.event_id)

        return True

    async def apply(self, event: DirectoryObservation) -> int | None:
        match event:
            case GuildMemberObservedIntegrationEvent():
                entity_id = event.user_id

            case GuildRoleObservedIntegrationEvent():
                entity_id = event.role_id

            case _:
                entity_id = None

        receipt = DirectoryObservationModel
        position = Decimal(event.stream_position)

        if entity_id is not None:
            later = (
                select(receipt.stream_position)
                .where(
                    receipt.guild_id == event.guild_id,
                    receipt.event_type == event.event_type,
                    receipt.entity_id == entity_id,
                    receipt.stream_position > position,
                )
                .exists()
            )

            if await self._session.scalar(select(later)):
                raise InboxMessageRejectedException(event_id=event.event_id)

        statement = (
            insert(receipt)
            .values(
                guild_id=event.guild_id,
                stream_position=position,
                observation_id=event.observation_id,
                event_id=event.event_id,
                event_type=event.event_type,
                entity_id=entity_id,
            )
            .on_conflict_do_nothing()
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
                .where(receipt.guild_id == guild_id, receipt.stream_position > position)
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
