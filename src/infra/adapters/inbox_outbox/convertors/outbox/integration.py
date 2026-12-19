from adaptix import P
from adaptix.conversion import (
    allow_unlinked_optional,
    impl_converter,
    link,
    link_function,
)

from src.infra.adapters.inbox_outbox.convertors.integration import (
    IntegrationEventMessageConvertor,
)
from src.infra.adapters.inbox_outbox.message import OutboxMessage
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)


class OutboxMessageIntegrationEventConvertor:
    @staticmethod
    @impl_converter(
        recipe=[
            link(P.accurate_at, P.created_at),
            link_function(IntegrationEventMessageConvertor.payload, P.payload),
            allow_unlinked_optional(P.id | P.status | P.published_at),
        ]
    )
    def to_message(event: BaseIntegrationEvent) -> OutboxMessage: ...
