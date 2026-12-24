import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from uuid import UUID

from src.application.command.base import BaseCommand, BaseCommandHandler
from src.application.handler_log import HandlerLogContext
from src.domain.aggregates.history.base import HistoryAggregate
from src.domain.event.base import DomainEvent
from src.domain.event_store.base import EventStore, SequenceEntry, StreamKey


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class HistoryCommand(BaseCommand):
    observation_id: UUID
    guild_id: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ObservationCommand(HistoryCommand):
    observed_at: datetime
    source: Literal["gateway", "reconciliation", "audit"]
    source_key: str
    delivery: Literal["live", "resume", "import", "unknown"]
    stream_position: int
    sync_id: UUID | None = None


@dataclass(
    slots=True,
    kw_only=True,
)
class ObservationHandler[T: HistoryCommand](BaseCommandHandler[T]):
    _event_store: EventStore

    def _log_context(
        self,
        logger: logging.Logger,
        command: T,
        **identifiers: str | None,
    ) -> HandlerLogContext:
        return HandlerLogContext(
            logger=logger,
            handler_name=type(self).__name__,
            operation="command.handle",
            observation_id=command.observation_id,
            guild_discord_id=command.guild_id,
            **identifiers,
        )

    async def _load[A: HistoryAggregate](
        self,
        key: StreamKey,
        aggregate_type: type[A],
        observation_id: UUID,
    ) -> tuple[A, list[DomainEvent]] | None:
        stream = await self._event_store.open_stream(key)
        aggregate_id = stream.aggregate_id

        if stream.created:
            return aggregate_type(id=aggregate_id), []

        if await self._event_store.has_observation(aggregate_id, observation_id):
            return None

        history = await self._event_store.load(aggregate_id)
        aggregate = (
            aggregate_type.rehydrate(history)
            if history
            else aggregate_type(id=aggregate_id)
        )

        return aggregate, history

    async def _save(
        self,
        observation_id: UUID,
        aggregate: HistoryAggregate,
    ) -> tuple[list[DomainEvent], list[SequenceEntry]]:
        events = aggregate.pull_events()

        if not events:
            return [], []

        entries = await self._event_store.save(
            events,
            expected_version=aggregate.loaded_version,
            observation_id=observation_id,
        )

        return events, entries
