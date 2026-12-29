from adaptix import P
from adaptix.conversion import (
    allow_unlinked_optional,
    impl_converter,
    link,
    link_constant,
)

from src.infra.adapters.inbox_outbox.message import OutboxMessage
from src.infra.db.models.outbox import OutboxMessageModel


class OutboxMessageModelConvertor:
    @staticmethod
    @impl_converter(
        recipe=[
            link(P.created_at, P.event_created_at),
            link_constant(P.created_at, value=None),
            allow_unlinked_optional(P.updated_at),
            allow_unlinked_optional(P.ordering_key),
            allow_unlinked_optional(P.ordering_position),
        ]
    )
    def to_orm(message: OutboxMessage) -> OutboxMessageModel: ...

    @staticmethod
    @impl_converter(recipe=[link(P.event_created_at, P.created_at)])
    def from_orm(model: OutboxMessageModel) -> OutboxMessage: ...
