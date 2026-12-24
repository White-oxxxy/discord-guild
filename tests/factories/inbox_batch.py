from collections.abc import Sequence
from dataclasses import dataclass, replace
from uuid import UUID

from sqlalchemy import and_, or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.uuid7 import uuid7_native
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageConflictException,
)
from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxMessage, InboxSubscription
from src.infra.adapters.inbox_outbox.subscriptions import InboxSubscriptionPolicy
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.db.convertors.inbox import InboxMessageModelConvertor
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class BatchConflict(InboxMessageConflictException):
    index: int


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class BatchInbox:
    session: AsyncSession
    mapper: InboxEventMapper
    convertor: InboxMessageModelConvertor

    async def add(self, events: Sequence[BaseIntegrationEvent]) -> None:
        assert 1 <= len(events) <= 50
        messages: dict[UUID, dict[str, object]] = {}
        deliveries: list[dict[str, object]] = []

        for index, event in enumerate(events):
            message = self.mapper.to_message(
                event, subscription=InboxSubscription.COMMAND
            )
            values = self.convertor.to_values(message)

            if message.event_id in messages:
                if messages[message.event_id] != values:
                    raise BatchConflict(event_id=message.event_id, index=index)

                continue

            messages[message.event_id] = values
            targets = InboxSubscriptionPolicy.subscriptions(event, message.subscription)

            for subscription in targets:
                deliveries.append(self._delivery(message, subscription))

        await self._insert_messages(messages, events)

        row = InboxDeliveryModel
        await self.session.execute(
            insert(row)
            .values(deliveries)
            .on_conflict_do_nothing(index_elements=[row.subscription, row.event_id])
        )

    def _delivery(
        self, message: InboxMessage, subscription: InboxSubscription
    ) -> dict[str, object]:
        if subscription != message.subscription:
            message = replace(message, id=uuid7_native(), subscription=subscription)

        delivery = self.convertor.to_delivery(message)

        return {
            column.name: getattr(delivery, column.name)
            for column in InboxDeliveryModel.__table__.columns
            if column.server_default is None
        }

    async def _insert_messages(
        self,
        messages: dict[UUID, dict[str, object]],
        events: Sequence[BaseIntegrationEvent],
    ) -> None:
        row = InboxMessageModel
        inserted = await self.session.scalars(
            insert(row)
            .values(list(messages.values()))
            .on_conflict_do_nothing(index_elements=[row.event_id])
            .returning(row.event_id)
        )
        existing = messages.keys() - set(inserted)

        if not existing:
            return

        matches = [
            and_(
                *(
                    getattr(row, key) == value
                    for key, value in messages[identity].items()
                )
            )
            for identity in existing
        ]
        confirmed = await self.session.scalars(
            select(row.event_id).where(or_(*matches))
        )

        conflicts = existing - set(confirmed)

        for index, event in enumerate(events):
            if event.event_id in conflicts:
                raise BatchConflict(event_id=event.event_id, index=index)
