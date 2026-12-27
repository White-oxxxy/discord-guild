import gc
import os
import tracemalloc
from functools import partial
from pathlib import Path
from statistics import median
from time import perf_counter
from timeit import repeat

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.db.models.base import BaseModel
from tests.factories.block_history import snapshot, timestamp
from tests.factories.event_store_inventory import inventory
from tests.factories.inventory_blocks import (
    STREAMS,
    apply_blocks,
    build_index,
    differences,
    read_blocks,
)
from tests.factories.paged_inventory import export_inventory
from tests.factories.stable_blocks import BLOCK

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_INVENTORY_COMPARISON") != "1",
    reason="Local inventory comparison only",
)


async def append(engine: AsyncEngine, first: int, last: int, count: int) -> None:
    async with engine.begin() as connection:
        await connection.exec_driver_sql(f"""
            INSERT INTO domain_events
            SELECT aggregate_id, current_version + i, gen_random_uuid(), 'fixture', 1,
                   now(), now(), NULL, jsonb_build_object('data', repeat('x', 256))
            FROM aggregate_streams CROSS JOIN generate_series(1, {count}) AS n(i)
            WHERE stream_key::INT BETWEEN {first} AND {last}
        """)
        await connection.exec_driver_sql("""
            INSERT INTO event_sequence_entries
            SELECT gen_random_uuid(), event_id, 'member-history', '11',
                   COALESCE((SELECT last_position FROM event_sequences), 0) +
                   row_number() OVER (ORDER BY e.aggregate_id, e.aggregate_version), e.recorded_at
            FROM domain_events e JOIN aggregate_streams s USING (aggregate_id)
            WHERE e.aggregate_version > s.current_version
        """)
        await connection.exec_driver_sql(f"""
            UPDATE aggregate_streams SET current_version = current_version + {count}, updated_at=now()
            WHERE stream_key::INT BETWEEN {first} AND {last}
        """)
        await connection.exec_driver_sql(f"""
            INSERT INTO event_sequences VALUES ('member-history','11',{(last - first + 1) * count})
            ON CONFLICT (sequence_name, sequence_key) DO UPDATE
            SET last_position = event_sequences.last_position + excluded.last_position
        """)


async def test_compare_inventory(migration_engine: AsyncEngine) -> None:
    engine = migration_engine
    async with engine.begin() as connection:
        await connection.run_sync(BaseModel.metadata.create_all)
        await connection.exec_driver_sql(f"""
            INSERT INTO aggregate_streams (aggregate_id, aggregate_type, stream_key, current_version)
            SELECT gen_random_uuid(), 'GuildMember', i::STRING, 0 FROM generate_series(1,{STREAMS}) AS n(i)
        """)

    await append(engine, 1, STREAMS, BLOCK - 1)
    start = await timestamp(engine)
    async with engine.begin() as connection:
        previous = await read_blocks(connection, start, None)

    for scenario in ("idle", "hot", "spread"):
        if scenario == "hot":
            await append(engine, 1, 1, BLOCK)
        elif scenario == "spread":
            await append(engine, 2, BLOCK + 1, 1)

        cut = await timestamp(engine)
        async with engine.begin() as connection:
            await connection.exec_driver_sql(f"SET TRANSACTION AS OF SYSTEM TIME {cut}")
            reference = await read_blocks(connection, cut, None)
            delta = await read_blocks(connection, cut, previous.heads)

        assert delta.heads == reference.heads
        assert delta.rows == {"idle": 65, "hot": 160, "spread": 1121}[scenario]

        methods = ("full", "flat", "tree")
        indexes = {
            method: build_index(previous.hashes, tree=method == "tree")
            for method in methods[1:]
        }
        expected = {
            method: build_index(reference.hashes, tree=method == "tree")
            for method in methods[1:]
        }
        for name, base in indexes.items():
            apply = partial(apply_blocks, base, delta.hashes, tree=name == "tree")
            assert apply() == expected[name]
            elapsed = median(repeat(apply, number=1000, repeat=5))
            print(scenario, name, "index update us", round(elapsed * 1000, 2))

        timings = {method: [] for method in methods}
        for iteration in range(8):
            shift = iteration % 3
            for method in methods[shift:] + methods[:shift]:
                peak = 0
                if iteration == 7:
                    assert not tracemalloc.is_tracing()
                    tracemalloc.start()

                try:
                    begin = perf_counter()
                    async with engine.begin() as connection:
                        await connection.exec_driver_sql(
                            f"SET TRANSACTION AS OF SYSTEM TIME {cut}"
                        )
                        if method == "full":
                            full = await inventory(connection)
                            rows = sum(t.count for t in full)
                            assert rows == reference.rows
                        else:
                            changes = await read_blocks(connection, cut, previous.heads)
                            rows = changes.rows
                            actual = apply_blocks(
                                indexes[method], changes.hashes, tree=method == "tree"
                            )
                            assert actual == expected[method]

                    duration = (perf_counter() - begin) * 1000
                finally:
                    if iteration == 7:
                        peak = tracemalloc.get_traced_memory()[1]
                        tracemalloc.stop()

                if iteration == 7:
                    print(
                        scenario,
                        method,
                        "rows",
                        rows,
                        "ms",
                        round(median(timings[method]), 2),
                        "peak KiB",
                        round(peak / 1024),
                    )
                elif iteration:
                    timings[method].append(duration)

        previous = reference

    for tree in (False, True):
        base = build_index(previous.hashes, tree=tree)
        for affected in ([], [17], list(range(2, 66, 2)), list(range(2, 130, 2))):
            damaged = apply_blocks(base, dict.fromkeys(affected, b"!" * 32), tree=tree)

            locate = partial(differences, base, damaged, tree=tree)

            assert locate() == affected
            print(
                "lookup us",
                tree,
                len(affected),
                round(median(repeat(locate, number=1000, repeat=5)) * 1000, 2),
            )


async def test_paged_memory(migration_engine: AsyncEngine, tmp_path: Path) -> None:
    engine = migration_engine
    async with engine.begin() as connection:
        await connection.run_sync(BaseModel.metadata.create_all)

    first = 1
    for streams in (32, 64, 512):
        async with engine.begin() as connection:
            await connection.exec_driver_sql(f"""
                INSERT INTO aggregate_streams (aggregate_id, aggregate_type, stream_key, current_version)
                SELECT gen_random_uuid(), 'GuildMember', i::STRING, 0
                FROM generate_series({first},{streams}) AS n(i)
            """)

        await append(engine, first, streams, 8)
        first = streams + 1
        previous = None

        for mode in ("full", "reuse", "reference"):
            cut = await timestamp(engine)
            gc.collect()
            assert not tracemalloc.is_tracing()
            tracemalloc.start()

            try:
                if mode == "reference":
                    expected = await snapshot(engine)
                    assert len(expected.heads.streams) == streams
                    del expected
                else:
                    receipt = await export_inventory(
                        engine,
                        cut,
                        tmp_path / f"{streams}-{mode}",
                        previous=previous,
                        page_size=32,
                        batch_size=32,
                    )
                    if previous is not None:
                        assert receipt.heads == previous.heads
                        assert receipt.blocks == previous.blocks
                    previous = receipt

                peak = tracemalloc.get_traced_memory()[1]
            finally:
                tracemalloc.stop()

            print(f"{streams=} {mode=} {peak=}")
