from src.application.command.directory_sync.observe_guild_directory_sync.command import (
    ObserveGuildDirectorySyncCommand,
)
from src.domain.event.directory_sync import (
    GuildDirectorySyncCompletedDomainEvent,
    GuildDirectorySyncDomainEvent,
    GuildDirectorySyncFailedDomainEvent,
    GuildDirectorySyncStartedDomainEvent,
)
from src.domain.values.directory_sync.base import DirectorySyncObservation
from src.domain.values.entity import EntityIdValue
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.member.base import Delivery


class DirectorySyncEventFactory:
    @staticmethod
    def from_command(
        aggregate_id: EntityIdValue,
        command: ObserveGuildDirectorySyncCommand,
    ) -> GuildDirectorySyncDomainEvent:
        observation = DirectorySyncObservation(
            guild_id=GuildDiscordIdValue(command.guild_id),
            sync_id=command.sync_id,
            scope=command.scope,
            observation_id=command.observation_id,
            stream_position=command.stream_position,
            observed_at=command.observed_at,
            delivery=Delivery(command.delivery),
        )

        if command.item_count is not None:
            return GuildDirectorySyncCompletedDomainEvent(
                aggregate_id=aggregate_id,
                observation=observation,
                item_count=command.item_count,
            )

        if command.failure_code is not None:
            return GuildDirectorySyncFailedDomainEvent(
                aggregate_id=aggregate_id,
                observation=observation,
                failure_code=command.failure_code,
            )

        return GuildDirectorySyncStartedDomainEvent(
            aggregate_id=aggregate_id,
            observation=observation,
        )
