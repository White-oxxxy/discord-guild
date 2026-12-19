from dataclasses import dataclass

from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.domain.values.profile.exception import ProfileValueException
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.observations.member_convertor import MemberObservationConvertor
from src.infra.adapters.observations.member_validator import MemberObservationValidator


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberCommandFactory:
    _validator: MemberObservationValidator
    _convertor: MemberObservationConvertor

    def to_command(self, event: BaseIntegrationEvent) -> ObserveGuildMemberCommand:
        observation = self._validator.validate(event)

        try:
            return self._convertor.to_command(observation)

        except ProfileValueException as err:
            raise InboxMessageRejectedException(event_id=event.event_id) from err
