from dataclasses import dataclass

from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberAuditObservedIntegrationEvent,
)
from src.infra.adapters.observations.base import ObservationValidator


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberAuditObservationValidator:
    _metadata: ObservationValidator

    def validate(
        self,
        event: BaseIntegrationEvent,
    ) -> GuildMemberAuditObservedIntegrationEvent:
        if (
            not isinstance(event, GuildMemberAuditObservedIntegrationEvent)
            or event.event_type != "guild.member_audit.observed"
        ):
            raise InboxMessageRejectedException(event_id=event.event_id)

        self._metadata.validate_metadata(event)

        return event
