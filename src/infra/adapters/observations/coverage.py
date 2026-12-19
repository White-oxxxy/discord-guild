from dataclasses import dataclass

from src.application.command.coverage.exception import CommandHandlerCoverageException
from src.application.command.coverage.observe_coverage.handler import (
    ObserveCoverageCommandHandler,
)
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.observations.coverage_factory import CoverageCommandFactory


@dataclass(
    slots=True,
    kw_only=True,
)
class CoverageChangedHandler:
    _factory: CoverageCommandFactory
    _observe: ObserveCoverageCommandHandler

    async def handle(self, event: BaseIntegrationEvent) -> None:
        command = self._factory.to_command(event)

        try:
            await self._observe.handle(command)

        except CommandHandlerCoverageException as err:
            raise InboxMessageRejectedException(event_id=event.event_id) from err
