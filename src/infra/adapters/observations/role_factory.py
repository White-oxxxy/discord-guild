from dataclasses import dataclass

from src.application.command.role.observe_guild_role.command import (
    ObserveGuildRoleCommand,
)
from src.domain.values.guild_role.exception import GuildRoleValueException
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.observations.role_convertor import RoleObservationConvertor
from src.infra.adapters.observations.role_validator import RoleObservationValidator


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class RoleCommandFactory:
    _validator: RoleObservationValidator
    _convertor: RoleObservationConvertor

    def to_command(self, event: BaseIntegrationEvent) -> ObserveGuildRoleCommand:
        observation = self._validator.validate(event)

        try:
            return self._convertor.to_command(observation)

        except GuildRoleValueException as err:
            raise InboxMessageRejectedException(event_id=event.event_id) from err
