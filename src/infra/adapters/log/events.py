from src.domain.event.base import DomainEvent
from src.infra.adapters.log.context import LogContext


def event_log_context(
    event: DomainEvent,
    **fields: object,
) -> LogContext:
    return LogContext(
        event_id=event.id,
        event_name=event.type.value,
        aggregate_id=event.aggregate_id.value,
        aggregate_type=None,
        aggregate_version=event.aggregate_version.value,
        **fields,
    )
