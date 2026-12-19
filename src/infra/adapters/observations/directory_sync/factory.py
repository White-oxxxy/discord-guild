from dataclasses import dataclass

from src.application.command.directory_sync.observe_guild_directory_sync.command import (
    ObserveGuildDirectorySyncCommand,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.observations.directory_sync.convertor import (
    DirectorySyncObservationConvertor,
)
from src.infra.adapters.observations.directory_sync.validator import (
    DirectorySyncObservationValidator,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class DirectorySyncCommandFactory:
    _validator: DirectorySyncObservationValidator
    _convertor: DirectorySyncObservationConvertor

    def to_command(
        self, event: BaseIntegrationEvent
    ) -> ObserveGuildDirectorySyncCommand:
        observation = self._validator.validate(event)

        return self._convertor.to_command(observation)
