from dataclasses import fields

from src.infra.adapters.inbox_outbox.convertors.contracts import (
    IntegrationEventTypeMap,
)
from src.infra.adapters.inbox_outbox.exception.integration import (
    IntegrationEventConversionException,
    IntegrationEventNotRegisteredException,
)
from src.infra.adapters.inbox_outbox.message import InboxMessage, OutboxMessage
from src.infra.adapters.inbox_outbox.validators.history import HistoryEventValidator
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_history import (
    GuildHistoryIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMembershipEndedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    HistoryCoverageIntegrationEvent,
)

INTEGRATION_METADATA = frozenset(field.name for field in fields(BaseIntegrationEvent))


class IntegrationEventValidator:
    def __init__(
        self,
        event_type_map: IntegrationEventTypeMap,
        history: HistoryEventValidator,
    ) -> None:
        self._history = history
        self._event_type_map = event_type_map

    def validate(
        self,
        event: BaseIntegrationEvent,
        *,
        outgoing: bool = False,
    ) -> None:
        event_class = self._event_type_map.get(
            source_context=event.source_context,
            event_type=event.event_type,
            event_version=event.event_version,
        )

        can_publish = self._event_type_map.can_publish(event_class)

        if event_class is not type(event) or outgoing != can_publish:
            raise IntegrationEventNotRegisteredException(event_name=event.event_type)

        self.validate_payload(event)

    def validate_payload(self, event: BaseIntegrationEvent) -> None:
        if isinstance(event, GuildHistoryIntegrationEvent):
            self._history.validate_fact(event)

        elif isinstance(event, GuildMembershipEndedIntegrationEvent):
            self._history.validate_departure(event)

        elif isinstance(event, HistoryCoverageIntegrationEvent):
            self._history.validate_coverage(event)

    def resolve(
        self,
        message: InboxMessage | OutboxMessage,
    ) -> type[BaseIntegrationEvent]:
        event_type = self._event_type_map.get(
            source_context=message.source_context,
            event_type=message.event_type,
            event_version=message.event_version,
        )

        can_publish = self._event_type_map.can_publish(event_type)

        if isinstance(message, OutboxMessage) != can_publish:
            raise IntegrationEventNotRegisteredException(event_name=message.event_type)

        if not isinstance(message.payload, dict) or INTEGRATION_METADATA.intersection(
            message.payload
        ):
            raise IntegrationEventConversionException(event_id=message.event_id)

        return event_type
