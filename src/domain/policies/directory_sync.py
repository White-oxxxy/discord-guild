from src.domain.event.directory_sync import (
    GuildDirectorySyncCompletedDomainEvent,
    GuildDirectorySyncDomainEvent,
    GuildDirectorySyncFailedDomainEvent,
    GuildDirectorySyncStartedDomainEvent,
)


def same_boundary(
    previous: GuildDirectorySyncDomainEvent,
    event: GuildDirectorySyncDomainEvent,
) -> bool:
    first = previous.observation
    second = event.observation

    if (
        first.guild_id != second.guild_id
        or first.sync_id != second.sync_id
        or first.scope != second.scope
        or first.stream_position != second.stream_position
        or first.observed_at != second.observed_at
    ):
        return False

    match previous, event:
        case (
            GuildDirectorySyncStartedDomainEvent(),
            GuildDirectorySyncStartedDomainEvent(),
        ):
            return True

        case (
            GuildDirectorySyncCompletedDomainEvent(),
            GuildDirectorySyncCompletedDomainEvent(),
        ):
            return previous.item_count == event.item_count

        case (
            GuildDirectorySyncFailedDomainEvent(),
            GuildDirectorySyncFailedDomainEvent(),
        ):
            return previous.failure_code == event.failure_code

        case _:
            return False
