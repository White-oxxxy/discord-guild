from adaptix import P
from adaptix.conversion import (
    allow_unlinked_optional,
    impl_converter,
    link,
    link_constant,
)

from src.infra.adapters.inbox_outbox.message import InboxMessage
from src.infra.db.models.inbox import InboxMessageModel


class InboxMessageModelConvertor:
    @staticmethod
    @impl_converter(
        recipe=[
            link(P.created_at, P.event_created_at),
            link_constant(P.created_at, value=None),
            allow_unlinked_optional(P.updated_at, P.queue_key, P.retry_key),
        ]
    )
    def to_orm(message: InboxMessage) -> InboxMessageModel: ...

    @staticmethod
    @impl_converter(recipe=[link(P.event_created_at, P.created_at)])
    def from_orm(model: InboxMessageModel) -> InboxMessage: ...
