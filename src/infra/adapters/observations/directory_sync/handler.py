from dataclasses import dataclass

from src.application.command.directory_sync.exception import (
    CommandHandlerDirectorySyncException,
)
from src.application.command.directory_sync.observe_guild_directory_sync.handler import (
    ObserveGuildDirectorySyncCommandHandler,
)
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.observations.directory_sync.factory import (
    DirectorySyncCommandFactory,
)


@dataclass(
    slots=True,
    kw_only=True,
)
class DirectorySyncObservedHandler:
    _factory: DirectorySyncCommandFactory
    _observe: ObserveGuildDirectorySyncCommandHandler

    async def handle(self, event: BaseIntegrationEvent) -> None:
        command = self._factory.to_command(event)

        try:
            await self._observe.handle(command)

        except CommandHandlerDirectorySyncException as err:
            raise InboxMessageRejectedException(event_id=event.event_id) from err
