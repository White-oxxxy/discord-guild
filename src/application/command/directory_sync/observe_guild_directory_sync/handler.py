import logging
from dataclasses import dataclass
from typing import override

from src.application.command.directory_sync.check import DirectorySyncCheck
from src.application.command.directory_sync.events import DirectorySyncEventFactory
from src.application.command.directory_sync.observe_guild_directory_sync.command import (
    ObserveGuildDirectorySyncCommand,
)
from src.application.command.directory_sync.observe_guild_directory_sync.exception import (
    ObservationIdentityConflictException,
)
from src.application.command.directory_sync.validator import validate_directory_sync
from src.application.command.observation import ObservationHandler
from src.domain.aggregates.directory_sync.base import GuildDirectorySyncAggregate
from src.domain.aggregates.directory_sync.exception import (
    GuildDirectorySyncAggregateException,
)
from src.domain.event_store.base import AggregateType, StreamKey

logger = logging.getLogger(__name__)


@dataclass(
    slots=True,
    kw_only=True,
)
class ObserveGuildDirectorySyncCommandHandler(
    ObservationHandler[ObserveGuildDirectorySyncCommand]
):
    _check: DirectorySyncCheck

    @override
    async def handle(self, command: ObserveGuildDirectorySyncCommand) -> None:
        context = self._log_context(logger, command, sync_id=str(command.sync_id))

        with context:
            validate_directory_sync(command)

            key = StreamKey(
                aggregate_type=AggregateType.GUILD_DIRECTORY_SYNC,
                guild_id=command.guild_id,
                entity_id=str(command.sync_id),
            )
            aggregate_id = await self._event_store.get_or_create_stream(key)
            history = await self._event_store.load(aggregate_id)
            run = (
                GuildDirectorySyncAggregate.rehydrate(history)
                if history
                else GuildDirectorySyncAggregate(id=aggregate_id)
            )

            event = DirectorySyncEventFactory.from_command(aggregate_id, command)

            try:
                run.observe(event)

            except GuildDirectorySyncAggregateException as err:
                raise ObservationIdentityConflictException() from err

            if run.current_version == run.loaded_version:
                context.unchanged = True
                return

            await self._save(command.observation_id, run)

            if run.start is not None and run.finish is not None:
                progress = await self._check.evaluate(run)
                logger.info(
                    "Directory sync boundaries received",
                    extra={
                        "scope": command.scope,
                        "sync_status": progress.status,
                        "expected_count": progress.expected_count,
                        "processed_count": progress.processed_count,
                    },
                )
