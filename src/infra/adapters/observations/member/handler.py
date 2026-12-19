from dataclasses import dataclass

from src.application.command.member.exception import CommandHandlerMemberException
from src.application.command.member.observe_guild_member.handler import (
    ObserveGuildMemberCommandHandler,
)
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.observations.member.factory import MemberCommandFactory


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberObservedHandler:
    _factory: MemberCommandFactory
    _observe: ObserveGuildMemberCommandHandler

    async def handle(self, event: BaseIntegrationEvent) -> None:
        command = self._factory.to_command(event)

        try:
            await self._observe.handle(command)

        except CommandHandlerMemberException as err:
            raise InboxMessageRejectedException(event_id=event.event_id) from err
