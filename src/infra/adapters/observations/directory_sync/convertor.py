from adaptix.conversion import impl_converter

from src.application.command.directory_sync.observe_guild_directory_sync.command import (
    ObserveGuildDirectorySyncCommand,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildDirectorySyncObservedIntegrationEvent,
)


class DirectorySyncObservationConvertor:
    @staticmethod
    @impl_converter()
    def to_command(
        event: GuildDirectorySyncObservedIntegrationEvent,
    ) -> ObserveGuildDirectorySyncCommand: ...
