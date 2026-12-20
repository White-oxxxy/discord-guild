from dataclasses import dataclass

from src.application.command.coverage.exception import CommandHandlerCoverageException
from src.application.command.coverage.observe_coverage.exception import (
    MissingCoverageVersionException,
)
from src.application.command.coverage.observe_coverage.handler import (
    ObserveCoverageCommandHandler,
)
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.observations.coverage.factory import CoverageCommandFactory


def coverage_retry_key(guild_id: str, family: str, version: int) -> str:
    return f"coverage:{guild_id}:{family}:{version}"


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

        except MissingCoverageVersionException as err:
            raise InboxMessageRejectedException(
                event_id=event.event_id,
                retry_key=coverage_retry_key(
                    command.guild_id, command.family.value, err.version
                ),
            ) from err

        except CommandHandlerCoverageException as err:
            raise InboxMessageRejectedException(event_id=event.event_id) from err
