from dataclasses import dataclass

from src.application.command.member_audit.observe_guild_member_audit.command import (
    ObserveGuildMemberAuditCommand,
)
from src.domain.values.exception import ValueObjectException
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.observations.member_audit.convertor import (
    MemberAuditObservationConvertor,
)
from src.infra.adapters.observations.member_audit.validator import (
    MemberAuditObservationValidator,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberAuditCommandFactory:
    _validator: MemberAuditObservationValidator
    _convertor: MemberAuditObservationConvertor

    def to_command(self, event: BaseIntegrationEvent) -> ObserveGuildMemberAuditCommand:
        observation = self._validator.validate(event)

        try:
            return self._convertor.to_command(observation)

        except ValueObjectException as err:
            raise InboxMessageRejectedException(event_id=event.event_id) from err
