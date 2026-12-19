from dataclasses import dataclass

from src.application.command.member_audit.exception import (
    CommandHandlerMemberAuditException,
)
from src.application.command.member_audit.observe_guild_member_audit.handler import (
    ObserveGuildMemberAuditCommandHandler,
)
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.observations.member_audit.factory import (
    MemberAuditCommandFactory,
)


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberAuditObservedHandler:
    _factory: MemberAuditCommandFactory
    _observe: ObserveGuildMemberAuditCommandHandler

    async def handle(self, event: BaseIntegrationEvent) -> None:
        command = self._factory.to_command(event)

        try:
            await self._observe.handle(command)

        except CommandHandlerMemberAuditException as err:
            raise InboxMessageRejectedException(event_id=event.event_id) from err
