from datetime import datetime
from uuid import UUID

from adaptix import P
from adaptix.conversion import impl_converter, link

from src.infra.adapters.inbox_outbox.message import (
    InboxMessage,
    InboxSubscription,
    MessageStatus,
)
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel


class InboxMessageModelConvertor:
    @staticmethod
    @impl_converter(recipe=[link(P.created_at, P.event_created_at)])
    def to_orm(message: InboxMessage) -> InboxMessageModel: ...

    @classmethod
    def to_values(cls, message: InboxMessage) -> dict[str, object]:
        model = cls.to_orm(message)

        return {
            column.name: getattr(model, column.name)
            for column in InboxMessageModel.__table__.columns
        }

    @staticmethod
    @impl_converter(recipe=[link(P.event_created_at, P.created_at)])
    def from_orm(
        model: InboxMessageModel,
        *,
        id: UUID,
        subscription: InboxSubscription,
        status: MessageStatus,
        processed_at: datetime | None,
    ) -> InboxMessage: ...

    @classmethod
    def from_delivery(cls, delivery: InboxDeliveryModel) -> InboxMessage:
        return cls.from_orm(
            delivery.message,
            id=delivery.id,
            subscription=delivery.subscription,
            status=delivery.status,
            processed_at=delivery.processed_at,
        )

    @staticmethod
    def to_delivery(message: InboxMessage) -> InboxDeliveryModel:
        queue_key = message.aggregate_id

        if (
            message.subscription
            in (InboxSubscription.COMMAND, InboxSubscription.EVIDENCE)
            and message.aggregate_type == "DiscordObservation"
        ):
            guild_id = message.payload.get("guild_id")

            if guild_id is not None:
                queue_key = str(guild_id)

        return InboxDeliveryModel(
            id=message.id,
            event_id=message.event_id,
            subscription=message.subscription,
            status=message.status,
            processed_at=message.processed_at,
            source_context=message.source_context,
            aggregate_type=message.aggregate_type,
            event_created_at=message.created_at,
            queue_key=queue_key,
        )
