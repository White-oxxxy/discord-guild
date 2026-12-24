from dataclasses import dataclass, replace
from enum import StrEnum

from msgspec import json

from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from tests.factories.checkpoint import CheckpointWriter, Position
from tests.factories.inbox_batch import BatchConflict
from tests.factories.quarantine_record import kafka_record


class Strategy(StrEnum):
    REPLAY = "replay"
    BISECT = "bisect"
    INDEX = "index"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Observation:
    record: KafkaRecord
    event: GuildMemberObservedIntegrationEvent


def observations(
    offset: int, events: list[GuildMemberObservedIntegrationEvent]
) -> list[Observation]:
    return [
        Observation(
            record=replace(
                kafka_record(), offset=offset + index, payload=json.encode(event)
            ),
            event=event,
        )
        for index, event in enumerate(events)
    ]


@dataclass(
    slots=True,
    kw_only=True,
)
class IsolationProbe:
    writer: CheckpointWriter
    attempts: int = 0

    async def _store(
        self,
        start: Position,
        items: list[Observation],
        blocked: KafkaRecord | None = None,
    ) -> Position:
        self.attempts += 1
        return await self.writer.store(
            start, [item.event for item in items], blocked=blocked
        )

    async def run(
        self, start: Position, items: list[Observation], strategy: Strategy
    ) -> Position:
        assert 1 <= len(items) <= 50
        assert all(
            item.record.offset == start.offset + index
            for index, item in enumerate(items)
        )

        if strategy == Strategy.BISECT:
            return await self._bisect(start, items)

        if strategy == Strategy.REPLAY:
            try:
                return await self._store(start, items)
            except BatchConflict:
                return await self._store(start, items)

        prefix = items
        blocked = None

        while True:
            try:
                return await self._store(start, prefix, blocked)
            except BatchConflict as error:
                assert 0 <= error.index < len(prefix)
                blocked = prefix[error.index].record
                prefix = prefix[: error.index]

    async def _bisect(self, start: Position, items: list[Observation]) -> Position:
        try:
            return await self._store(start, items)
        except BatchConflict:
            if len(items) == 1:
                return await self._store(start, [], items[0].record)

        middle = len(items) // 2
        position = await self._bisect(start, items[:middle])

        if position.offset < items[middle].record.offset:
            return position

        return await self._bisect(position, items[middle:])
