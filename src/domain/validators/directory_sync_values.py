from typing import TYPE_CHECKING

from src.domain.validators.discord_id import is_snowflake
from src.domain.validators.values import require_position, require_utc, require_uuid
from src.domain.values.directory_sync.exception import (
    InvalidDirectorySyncObservationException,
)
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.member.base import Delivery

if TYPE_CHECKING:
    from src.domain.values.directory_sync.base import DirectorySyncObservation


def validate_sync_observation(observation: DirectorySyncObservation) -> None:
    require_uuid(observation.sync_id)
    require_uuid(observation.observation_id)
    require_position(observation.stream_position)
    require_utc(observation.observed_at)

    if (
        not isinstance(observation.guild_id, GuildDiscordIdValue)
        or not is_snowflake(observation.guild_id.value)
        or observation.scope not in ("members", "roles")
        or not isinstance(observation.delivery, Delivery)
        or observation.stream_position >= 2**64
    ):
        raise InvalidDirectorySyncObservationException()
