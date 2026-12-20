import logging
from dataclasses import dataclass
from typing import override

from src.application.command.coverage.observe_coverage.command import (
    ObserveCoverageCommand,
)
from src.application.command.coverage.observe_coverage.exception import (
    CoverageConflictException,
    MissingCoverageVersionException,
)
from src.application.command.coverage.validator import validate_coverage
from src.application.command.observation import ObservationHandler
from src.domain.aggregates.coverage.base import GuildHistoryCoverageAggregate
from src.domain.aggregates.coverage.exception import (
    CoverageVersionConflictException,
    GuildHistoryCoverageAggregateException,
)
from src.domain.event.coverage import GuildHistoryCoverageChangedDomainEvent
from src.domain.event_store.base import AggregateType, StreamKey
from src.domain.values.coverage.base import CoverageKey
from src.domain.values.guild import GuildDiscordIdValue

logger = logging.getLogger(__name__)


@dataclass(
    slots=True,
    kw_only=True,
)
class ObserveCoverageCommandHandler(ObservationHandler[ObserveCoverageCommand]):
    @override
    async def handle(self, command: ObserveCoverageCommand) -> None:
        context = self._log_context(logger, command)

        with context:
            validate_coverage(command)

            key = StreamKey(
                aggregate_type=AggregateType.GUILD_HISTORY_COVERAGE,
                guild_id=command.guild_id,
                entity_id=command.family.value,
            )
            loaded = await self._load(
                key, GuildHistoryCoverageAggregate, command.observation_id
            )

            if loaded is None:
                context.unchanged = True
                return

            coverage, _ = loaded
            event = GuildHistoryCoverageChangedDomainEvent(
                aggregate_id=coverage.id,
                key=CoverageKey(
                    guild_id=GuildDiscordIdValue(command.guild_id),
                    family=command.family,
                ),
                checkpoint=command.checkpoint,
                gap=command.gap,
            )

            try:
                coverage.observe(event)

            except CoverageVersionConflictException as err:
                checkpoint = coverage.checkpoint
                previous = checkpoint.collector_version if checkpoint else None
                incoming = command.checkpoint.collector_version

                if incoming is not None and incoming > (previous or 0) + 1:
                    raise MissingCoverageVersionException(version=incoming) from err

                raise CoverageConflictException() from err

            except GuildHistoryCoverageAggregateException as err:
                raise CoverageConflictException() from err

            if coverage.current_version == coverage.loaded_version:
                context.unchanged = True
                return

            await self._save(command.observation_id, coverage)
