from uuid import UUID

from src.application.command.validator import utc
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


class RoleObservationValidator:
    @staticmethod
    def validate(event: BaseIntegrationEvent) -> GuildRoleObservedIntegrationEvent:
        if (
            not isinstance(event, GuildRoleObservedIntegrationEvent)
            or event.event_type != "guild.role.observed"
            or type(event.event_version) is not int
            or not isinstance(event.event_id, UUID)
            or not event.event_id.int
            or not utc(event.accurate_at)
        ):
            raise InboxMessageRejectedException(event_id=event.event_id)

        ObservationValidator.validate_metadata(event)

        if (event.name is None) != (event.position is None):
            raise InboxMessageRejectedException(event_id=event.event_id)

        return event
