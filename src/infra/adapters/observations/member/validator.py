from dataclasses import dataclass

from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.observations.base import ObservationValidator


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberObservationValidator:
    _metadata: ObservationValidator

    def validate(
        self, event: BaseIntegrationEvent
    ) -> GuildMemberObservedIntegrationEvent:
        if (
            not isinstance(event, GuildMemberObservedIntegrationEvent)
            or event.event_type != "guild.member.observed"
        ):
            raise InboxMessageRejectedException(event_id=event.event_id)

        self._metadata.validate_metadata(event)

        return event
