from src.application.command.role.observe_guild_role.command import (
    ObserveGuildRoleCommand,
)
from src.application.command.role.observe_guild_role.exception import (
    InvalidObservationException,
)
from src.application.command.validator import validate_observation
from src.domain.values.guild_role.base import RoleDetails


def validate_role(command: ObserveGuildRoleCommand) -> None:
    validate_observation(command, InvalidObservationException, command.role_id)

    if command.action == "snapshot":
        if command.source != "reconciliation" or command.sync_id is None:
            raise InvalidObservationException()

    elif (
        command.action not in ("create", "update", "delete")
        or command.source != "gateway"
        or command.sync_id is not None
    ):
        raise InvalidObservationException()

    if command.action == "delete":
        if command.details is not None:
            raise InvalidObservationException()

    elif not isinstance(command.details, RoleDetails):
        raise InvalidObservationException()
