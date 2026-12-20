from typing import TYPE_CHECKING

from src.domain.validators.discord_id import is_snowflake
from src.domain.validators.values import (
    non_blank,
    require_position,
    require_utc,
    require_uuid,
)
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.guild_role.exception import (
    InvalidRoleDetailsException,
    InvalidRoleKeyException,
    InvalidRoleObservationException,
)
from src.domain.values.member.base import Delivery, Source
from src.domain.values.role import RoleDiscordIdValue

if TYPE_CHECKING:
    from src.domain.values.guild_role.base import RoleDetails, RoleKey, RoleObservation


class RoleValueValidator:
    @staticmethod
    def validate_key(key: RoleKey) -> None:
        if (
            not isinstance(key.guild_id, GuildDiscordIdValue)
            or not isinstance(key.role_id, RoleDiscordIdValue)
            or not is_snowflake(key.guild_id.value)
            or not is_snowflake(key.role_id.value)
        ):
            raise InvalidRoleKeyException()

    @staticmethod
    def validate_details(details: RoleDetails) -> None:
        if (
            not non_blank(details.name)
            or type(details.position) is not int
            or not 0 <= details.position < 2**32
        ):
            raise InvalidRoleDetailsException()

        if details.color is not None and (
            type(details.color) is not int or not 0 <= details.color <= 0xFFFFFF
        ):
            raise InvalidRoleDetailsException()

        if details.permissions is not None and (
            type(details.permissions) is not int or details.permissions < 0
        ):
            raise InvalidRoleDetailsException()

    @staticmethod
    def validate_observation(observation: RoleObservation) -> None:
        from src.domain.values.guild_role.base import RoleKey

        if (
            not isinstance(observation.key, RoleKey)
            or not isinstance(observation.source, Source)
            or not isinstance(observation.delivery, Delivery)
        ):
            raise InvalidRoleObservationException()

        require_uuid(observation.observation_id)
        require_position(observation.stream_position)
        require_utc(observation.observed_at)

        if observation.occurred_at is not None:
            require_utc(observation.occurred_at)

            if observation.occurred_at > observation.observed_at:
                raise InvalidRoleObservationException()
