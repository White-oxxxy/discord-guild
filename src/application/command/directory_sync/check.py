import logging
from dataclasses import dataclass
from typing import Literal

from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.application.ports.readers.directory_sync.reader import DirectorySyncReader
from src.domain.aggregates.directory_sync.base import GuildDirectorySyncAggregate
from src.domain.event.directory_sync import GuildDirectorySyncFailedDomainEvent
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.event_store.exception import StreamNotFoundException

logger = logging.getLogger(__name__)

type SyncStatus = Literal[
    "waiting_for_start", "running", "failed", "incomplete", "conflict", "matched"
]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class DirectorySyncProgress:
    status: SyncStatus
    expected_count: int | None = None
    processed_count: int | None = None
    failure_code: str | None = None
    member_count: int | None = None


@dataclass(
    slots=True,
    kw_only=True,
)
class DirectorySyncCheck:
    _reader: DirectorySyncReader
    _positions: DirectoryPositionReader
    _event_store: EventStore

    async def recheck(self, guild_id: str, first: int, through: int) -> None:
        for sync_id in await self._reader.completed(guild_id, first, through):
            key = StreamKey(
                aggregate_type=AggregateType.GUILD_DIRECTORY_SYNC,
                guild_id=guild_id,
                entity_id=sync_id,
            )
            stream = await self._event_store.find_stream(key)

            if stream is None:
                raise StreamNotFoundException()

            history = await self._event_store.load(stream)
            run = GuildDirectorySyncAggregate.rehydrate(history)
            progress = await self.evaluate(run)

            logger.info(
                "Directory sync rechecked",
                extra={
                    "guild_id": guild_id,
                    "sync_id": sync_id,
                    "applied_position": through,
                    "sync_status": progress.status,
                    "expected_count": progress.expected_count,
                    "processed_count": progress.processed_count,
                    "member_count": progress.member_count,
                },
            )

    async def evaluate(self, run: GuildDirectorySyncAggregate) -> DirectorySyncProgress:
        start, finish = run.start, run.finish

        if isinstance(finish, GuildDirectorySyncFailedDomainEvent):
            return DirectorySyncProgress(
                status="failed", failure_code=finish.failure_code
            )

        if start is None:
            return DirectorySyncProgress(status="waiting_for_start")

        if finish is None:
            return DirectorySyncProgress(status="running")

        items = await self._reader.items(start.observation, finish.observation)
        status: SyncStatus
        position = None

        if items.conflict or items.processed_count > finish.item_count:
            status = "conflict"

        elif items.processed_count < finish.item_count:
            status = "incomplete"

        else:
            position = await self._positions.confirmed_position(
                start.observation.guild_id.value
            )
            status = "incomplete" if position is None else "matched"

        member_count = None

        if (
            position is not None
            and start.observation.scope == "members"
            and position >= finish.observation.stream_position
        ):
            member_count = await self._reader.member_count(
                start.observation, finish.observation
            )

        return DirectorySyncProgress(
            status=status,
            member_count=member_count,
            expected_count=finish.item_count,
            processed_count=items.processed_count,
        )
