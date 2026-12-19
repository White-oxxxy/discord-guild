from collections.abc import Callable
from functools import cache
from operator import attrgetter

from adaptix import P
from adaptix.conversion import allow_unlinked_optional, coercer, get_converter, link

from src.domain.event.base import DomainEvent
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.entity import EntityIdValue
from src.infra.adapters.inbox_outbox.convertors.contracts import (
    IntegrationEventTypeMap,
)
from src.infra.adapters.inbox_outbox.exception.integration import (
    IntegrationEventConversionException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)


class DomainEventIntegrationEventConvertor:
    @staticmethod
    def _aggregate_id(value: EntityIdValue) -> str:
        return str(value.value)

    @classmethod
    @cache
    def _get_converter(
        cls,
        src: type[DomainEvent],
        dst: type[BaseIntegrationEvent],
    ) -> Callable[[DomainEvent], BaseIntegrationEvent]:
        return get_converter(
            src=src,
            dst=dst,
            recipe=[
                link(P[src].id, P[dst].event_id),
                link(P[src].created_at, P[dst].accurate_at),
                allow_unlinked_optional(
                    P[dst].event_type
                    | P[dst].event_version
                    | P[dst].source_context
                    | P[dst].aggregate_type
                ),
                coercer(EntityIdValue, str, cls._aggregate_id),
                coercer(AggregateVersion, int | None, attrgetter("value")),
            ],
        )

    def __init__(self, event_type_map: IntegrationEventTypeMap) -> None:
        self._event_type_map = event_type_map

    def to_integration_event(self, event: DomainEvent) -> BaseIntegrationEvent:
        event_class = self._event_type_map.get_by_domain(type(event))

        try:
            converter = self._get_converter(src=type(event), dst=event_class)

            return converter(event)

        except Exception as err:
            raise IntegrationEventConversionException(event_id=event.id) from err
