from dataclasses import dataclass

from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildRoleObservedIntegrationEvent,
)
from src.infra.adapters.observations.base import ObservationValidator


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class RoleObservationValidator:
    _metadata: ObservationValidator

    def validate(
        self, event: BaseIntegrationEvent
    ) -> GuildRoleObservedIntegrationEvent:
        if (
            not isinstance(event, GuildRoleObservedIntegrationEvent)
            or event.event_type != "guild.role.observed"
        ):
            raise InboxMessageRejectedException(event_id=event.event_id)

        self._metadata.validate_metadata(event)

        if (event.name is None) != (event.position is None):
            raise InboxMessageRejectedException(event_id=event.event_id)

        return event
