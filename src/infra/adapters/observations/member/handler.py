from dataclasses import dataclass

from src.application.command.member.confirm_member_presence.handler import (
    ConfirmMemberPresenceHandler,
)
from src.application.command.member.exception import CommandHandlerMemberException
from src.application.command.member.observe_guild_member.exception import (
    MissingMemberTransitionException,
)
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


def member_retry_key(guild_id: str, position: int) -> str:
    return f"member:{guild_id}:{position}"


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberObservedHandler:
    _factory: MemberCommandFactory
    _observe: ObserveGuildMemberCommandHandler
    _confirm: ConfirmMemberPresenceHandler

    async def handle(
        self, event: BaseIntegrationEvent, *, confirm_presence: bool = False
    ) -> None:
        command = self._factory.to_command(event)

        try:
            await self._observe.handle(command)

            if confirm_presence:
                await self._confirm.handle(command)

        except MissingMemberTransitionException as err:
            raise InboxMessageRejectedException(
                event_id=event.event_id,
                retry_key=member_retry_key(command.guild_id, command.stream_position),
            ) from err

        except CommandHandlerMemberException as err:
            raise InboxMessageRejectedException(event_id=event.event_id) from err
