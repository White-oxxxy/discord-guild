from typing import TYPE_CHECKING

from src.domain.event.base import DomainEvent
from src.infra.adapters.log.context import LogContext
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)

if TYPE_CHECKING:
    from src.infra.db.models.inbox import InboxMessageModel
    from src.infra.db.models.outbox import OutboxMessageModel


def event_log_context(
    event: DomainEvent | BaseIntegrationEvent | InboxMessageModel | OutboxMessageModel,
    **fields: object,
) -> LogContext:
    if isinstance(event, DomainEvent):
        return LogContext(
            event_id=event.id,
            event_name=event.type.value,
            aggregate_id=event.aggregate_id.value,
            aggregate_type=None,
            aggregate_version=event.aggregate_version.value,
            **fields,
        )

    return LogContext(
        event_id=event.event_id,
        event_name=event.event_type,
        aggregate_id=event.aggregate_id,
        aggregate_type=event.aggregate_type,
        aggregate_version=event.aggregate_version,
        **fields,
    )
