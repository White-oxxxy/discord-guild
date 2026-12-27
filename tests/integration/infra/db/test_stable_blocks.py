from uuid import UUID

import pytest
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.db.models.base import BaseModel
from src.infra.db.models.event_store import (
    EventSequenceEntryModel,
)
from tests.factories.block_history import append, snapshot

PRIMARY = ("member-history", "11")
NEIGHBOR = ("member-history", "22")
SECONDARY = ("test-history", "11")


async def test_stable_blocks_across_new_streams_and_sequence_boundaries(
    migration_engine: AsyncEngine,
) -> None:
    engine = migration_engine
    first, middle, last = (UUID(int=i) for i in (1, 2, 3))

    async with engine.begin() as connection:
        await connection.run_sync(BaseModel.metadata.create_all)
        await append(connection, first, 1, 31, (PRIMARY, SECONDARY))
        await append(connection, last, 1, 32, (NEIGHBOR,))

    original = await snapshot(engine)

    async with engine.begin() as connection:
        await append(connection, middle, 1, 0, ())

    inserted = await snapshot(engine, original.heads)
    empty_key = ("aggregate_streams", middle, 0)
    assert inserted.rows == 6
    assert inserted.hashes.keys() - original.hashes.keys() == {empty_key}
    unchanged = original.hashes | inserted.hashes
    assert unchanged == (await snapshot(engine)).hashes
    assert all(unchanged[key] == digest for key, digest in original.hashes.items())

    async with engine.begin() as connection:
        await append(connection, first, 32, 129, (PRIMARY, SECONDARY))
        await append(connection, last, 33, 33, (NEIGHBOR,))

    delta = await snapshot(engine, inserted.heads)
    complete = await snapshot(engine)
    assert unchanged | delta.hashes == complete.hashes
    assert delta.rows == 6 + 3 * 129 + 2
    assert complete.rows == 6 + 3 * 129 + 2 * 33

    for entity in (
        ("domain_events", first),
        ("event_sequence_entries", PRIMARY),
        ("event_sequence_entries", SECONDARY),
    ):
        assert {k[2] for k in delta.hashes if k[:2] == entity} == {1, 33, 65, 97, 129}

    for entity in (("domain_events", last), ("event_sequence_entries", NEIGHBOR)):
        assert (*entity, 1) not in delta.hashes
        assert (*entity, 33) in delta.hashes
        assert complete.hashes[*entity, 1] == original.hashes[*entity, 1]

    async with engine.begin() as connection:
        await connection.execute(
            delete(EventSequenceEntryModel).where(
                EventSequenceEntryModel.sequence_name == SECONDARY[0],
                EventSequenceEntryModel.position == 65,
            )
        )

    with pytest.raises(AssertionError, match="Position gap"):
        await snapshot(engine)
