from src.application.command.directory_sync.observe_guild_directory_sync.command import (
    ObserveGuildDirectorySyncCommand,
)
from src.application.command.directory_sync.observe_guild_directory_sync.exception import (
    InvalidObservationException,
)
from src.application.command.validator import validate_observation
from src.domain.validators.directory_sync import valid_failure_code, valid_item_count


def validate_directory_sync(command: ObserveGuildDirectorySyncCommand) -> None:
    validate_observation(command, InvalidObservationException)

    if (
        command.sync_id is None
        or command.source != "reconciliation"
        or command.scope not in ("members", "roles")
        or command.source_key != f"{command.sync_id}:{command.status}"
    ):
        raise InvalidObservationException()

    match command.status:
        case "started":
            valid = command.item_count is None and command.failure_code is None

        case "completed":
            valid = (
                valid_item_count(command.item_count) and command.failure_code is None
            )

        case "failed":
            valid = command.item_count is None and valid_failure_code(
                command.failure_code
            )

        case _:
            valid = False

    if not valid:
        raise InvalidObservationException()
