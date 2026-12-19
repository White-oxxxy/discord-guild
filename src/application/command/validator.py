from datetime import datetime, timedelta
from uuid import UUID

from src.application.command.exception import CommandHandlerException
from src.application.command.observation import ObservationCommand
from src.domain.validators.discord_id import is_snowflake
from src.domain.validators.values import non_blank


def valid_id(value: object) -> bool:
    return isinstance(value, str) and is_snowflake(value)


def utc(value: object) -> bool:
    return isinstance(value, datetime) and value.utcoffset() == timedelta(0)


def validate_observation(
    command: ObservationCommand,
    error: type[CommandHandlerException],
    *identifiers: str,
) -> None:
    if (
        not isinstance(command.observation_id, UUID)
        or not command.observation_id.int
        or not valid_id(command.guild_id)
        or not all(valid_id(value) for value in identifiers)
        or not utc(command.observed_at)
        or not non_blank(command.source_key)
        or command.delivery not in ("live", "resume", "import", "unknown")
        or type(command.stream_position) is not int
        or not 0 < command.stream_position < 2**64
    ):
        raise error()

    if command.sync_id is not None and (
        not isinstance(command.sync_id, UUID) or not command.sync_id.int
    ):
        raise error()
