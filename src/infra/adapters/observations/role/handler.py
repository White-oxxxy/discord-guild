from dataclasses import dataclass

from src.application.command.role.exception import CommandHandlerRoleException
from src.application.command.role.observe_guild_role.handler import (
    ObserveGuildRoleCommandHandler,
)
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.observations.role.factory import RoleCommandFactory


@dataclass(
    slots=True,
    kw_only=True,
)
class RoleObservedHandler:
    _factory: RoleCommandFactory
    _observe: ObserveGuildRoleCommandHandler

    async def handle(self, event: BaseIntegrationEvent) -> None:
        command = self._factory.to_command(event)

        try:
            await self._observe.handle(command)

        except CommandHandlerRoleException as err:
            raise InboxMessageRejectedException(event_id=event.event_id) from err
