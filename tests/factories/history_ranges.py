from dataclasses import dataclass
from decimal import Decimal
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from src.infra.db.models.event_store import AggregateStreamModel, EventSequenceModel

type SequenceKey = tuple[str, str]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class HistoryHeads:
    cut: Decimal
    streams: dict[UUID, tuple[str, str, int]]
    sequences: dict[SequenceKey, int]


async def history_heads(engine: AsyncEngine, cut: Decimal) -> HistoryHeads:
    async with engine.begin() as connection:
        await connection.exec_driver_sql(f"SET TRANSACTION AS OF SYSTEM TIME {cut}")
        return await read_heads(connection, cut)


async def read_heads(connection: AsyncConnection, cut: Decimal) -> HistoryHeads:
    streams = AggregateStreamModel
    sequences = EventSequenceModel

    versions = await connection.execute(
        select(
            streams.aggregate_id,
            streams.aggregate_type,
            streams.stream_key,
            streams.current_version,
        )
    )
    positions = await connection.execute(
        select(sequences.sequence_name, sequences.sequence_key, sequences.last_position)
    )

    return HistoryHeads(
        cut=cut,
        streams={
            identity: (kind, key, version) for identity, kind, key, version in versions
        },
        sequences={(name, key): int(position) for name, key, position in positions},
    )


def appended_ranges[K](previous: dict[K, int], current: dict[K, int]) -> dict[K, range]:
    assert previous.keys() <= current.keys(), "Missing history head"
    ranges = {}

    for key, end in current.items():
        start = previous.get(key, 0)
        assert end >= start, "History head regressed"

        if key not in previous or end > start:
            ranges[key] = range(start + 1, end + 1)

    return ranges


def history_ranges(
    previous: HistoryHeads, current: HistoryHeads
) -> tuple[dict[UUID, range], dict[SequenceKey, range]]:
    assert current.cut > previous.cut, "Invalid cut order"

    for identity in previous.streams.keys() & current.streams.keys():
        assert previous.streams[identity][:2] == current.streams[identity][:2], (
            "Stream identity changed"
        )

    return (
        appended_ranges(
            {key: value[2] for key, value in previous.streams.items()},
            {key: value[2] for key, value in current.streams.items()},
        ),
        appended_ranges(previous.sequences, current.sequences),
    )
