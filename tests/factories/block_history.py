from decimal import Decimal
from uuid import UUID, uuid4

from sqlalchemy import insert, text, update
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from src.infra.db.models.event_store import (
    AggregateStreamModel,
    DomainEventModel,
    EventSequenceEntryModel,
    EventSequenceModel,
)
from tests.factories.history_ranges import HistoryHeads, SequenceKey
from tests.factories.stable_blocks import BlockInventory, read_inventory


async def timestamp(engine: AsyncEngine) -> Decimal:
    async with engine.connect() as connection:
        return (
            await connection.execute(text("SELECT cluster_logical_timestamp()"))
        ).scalar_one()


async def snapshot(
    engine: AsyncEngine, previous: HistoryHeads | None = None
) -> BlockInventory:
    async with engine.begin() as connection:
        cut = (
            await connection.execute(text("SELECT cluster_logical_timestamp()"))
        ).scalar_one()
        return await read_inventory(connection, cut, previous)


async def append(
    connection: AsyncConnection,
    stream: UUID,
    start: int,
    end: int,
    sequences: tuple[SequenceKey, ...],
) -> None:
    if start == 1:
        await connection.execute(
            insert(AggregateStreamModel).values(
                aggregate_id=stream,
                aggregate_type="GuildMember",
                stream_key=str(stream),
                current_version=end,
            )
        )
    else:
        await connection.execute(
            update(AggregateStreamModel)
            .where(AggregateStreamModel.aggregate_id == stream)
            .values(current_version=end)
        )

    if not end:
        return

    ids = {version: uuid4() for version in range(start, end + 1)}
    await connection.execute(
        insert(DomainEventModel).values(created_at=text("now()")),
        [
            dict(
                aggregate_id=stream,
                aggregate_version=version,
                event_id=identity,
                event_type="fixture",
                schema_version=1,
                payload={},
            )
            for version, identity in ids.items()
        ],
    )

    for name, key in sequences:
        if start == 1:
            await connection.execute(
                insert(EventSequenceModel).values(
                    sequence_name=name,
                    sequence_key=key,
                    last_position=end,
                )
            )
        else:
            await connection.execute(
                update(EventSequenceModel)
                .where(
                    EventSequenceModel.sequence_name == name,
                    EventSequenceModel.sequence_key == key,
                )
                .values(last_position=end)
            )

        await connection.execute(
            insert(EventSequenceEntryModel).values(recorded_at=text("now()")),
            [
                dict(
                    id=uuid4(),
                    domain_event_id=identity,
                    sequence_name=name,
                    sequence_key=key,
                    position=version,
                )
                for version, identity in ids.items()
            ],
        )
