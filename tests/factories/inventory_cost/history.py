from dataclasses import dataclass, replace
from decimal import Decimal
from pathlib import Path

from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from src.infra.db.models.base import BaseModel
from tests.factories.block_history import timestamp
from tests.factories.paged_inventory import Receipt, export_inventory


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class History:
    initial: Decimal
    hot: Decimal
    spread: Decimal
    idle: Decimal
    streams: int
    depth: int
    sequences: int


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Comparison:
    scenario: str
    previous: Receipt
    expected: Receipt
    returned: int
    rebuild: bool = False
    ordered_scan: bool = True
    page_size: int = 64


async def extend(
    connection: AsyncConnection, additions: str, payload: int, sequences: int
) -> None:
    await connection.exec_driver_sql(f"""
        INSERT INTO domain_events (
            aggregate_id, aggregate_version, event_id, event_type, schema_version,
            created_at, recorded_at, payload
        )
        SELECT aggregate_id, current_version + i, gen_random_uuid(), 'fixture', 1,
               now(), now(), jsonb_build_object('data', repeat('x', {payload}))
        FROM aggregate_streams
        CROSS JOIN LATERAL generate_series(1, {additions}) AS n(i)
    """)
    await connection.exec_driver_sql(f"""
        INSERT INTO event_sequence_entries
        SELECT gen_random_uuid(), event_id, 'member-history', owner,
               coalesce(last_position, 0) +
               row_number() OVER (PARTITION BY owner ORDER BY aggregate_id, aggregate_version),
               recorded_at
        FROM (
            SELECT event_id, aggregate_id, aggregate_version, recorded_at,
                   (11 + (stream_key::INT - 1) % {sequences})::STRING AS owner
            FROM domain_events e JOIN aggregate_streams s USING (aggregate_id)
            WHERE e.aggregate_version > s.current_version
        ) AS additions
        LEFT JOIN event_sequences ON sequence_key = owner AND sequence_name = 'member-history'
    """)
    await connection.exec_driver_sql(f"""
        UPDATE aggregate_streams
           SET current_version = current_version + ({additions}), updated_at = now()
         WHERE ({additions}) > 0
    """)
    await connection.exec_driver_sql("""
        UPSERT INTO event_sequences
        SELECT sequence_name, sequence_key, max(position)
          FROM event_sequence_entries GROUP BY sequence_name, sequence_key
    """)


async def prepare_history(
    engine: AsyncEngine, *, streams: int, depth: int, payload: int, sequences: int = 1
) -> History:
    assert streams > 0 and depth > 0 and payload > 0
    assert sequences > 0 and streams % sequences == 0

    async with engine.begin() as connection:
        await connection.run_sync(BaseModel.metadata.create_all)
        await connection.exec_driver_sql(f"""
            INSERT INTO aggregate_streams (aggregate_id, aggregate_type, stream_key, current_version)
            SELECT gen_random_uuid(), 'GuildMember', i::STRING, 0
            FROM generate_series(1, {streams}) AS n(i)
        """)

    async with engine.begin() as connection:
        await extend(
            connection, f"{depth} + (stream_key::INT - 1) % 64", payload, sequences
        )
    initial = await timestamp(engine)

    async with engine.begin() as connection:
        await extend(
            connection,
            f"CASE WHEN stream_key = '{streams}' THEN {streams} ELSE 0 END",
            payload,
            sequences,
        )
    hot = await timestamp(engine)

    async with engine.begin() as connection:
        await extend(connection, "1", payload, sequences)
    spread = await timestamp(engine)

    return History(
        initial=initial,
        hot=hot,
        spread=spread,
        idle=await timestamp(engine),
        streams=streams,
        depth=depth,
        sequences=sequences,
    )


async def comparisons(
    engine: AsyncEngine, history: History, size: int, folder: Path
) -> list[Comparison]:
    folder.mkdir()
    initial, hot, spread = [
        await export_inventory(
            engine, cut, folder / name, block_size=size, page_size=512
        )
        for name, cut in (
            ("initial", history.initial),
            ("hot", history.hot),
            ("spread", history.spread),
        )
    ]

    count = history.streams
    heads = count + history.sequences
    versions = [history.depth + i % 64 for i in range(count)]
    events = sum(versions)
    counters = [
        sum(versions[index :: history.sequences]) for index in range(history.sequences)
    ]
    hot_tail = versions[-1] % size + counters[-1] % size
    versions[-1] += count
    counters[-1] += count
    spread_tail = sum(value % size for value in (*versions, *counters))

    full = Comparison(
        scenario="full",
        rebuild=True,
        previous=hot,
        expected=spread,
        returned=heads + 2 * (events + 2 * count),
    )
    return [
        Comparison(
            scenario="hot",
            previous=initial,
            expected=hot,
            returned=heads + 2 * count + hot_tail,
        ),
        Comparison(
            scenario="spread",
            previous=hot,
            expected=spread,
            returned=heads + 2 * count + spread_tail,
        ),
        Comparison(
            scenario="idle",
            previous=spread,
            expected=replace(spread, cut=history.idle),
            returned=heads,
        ),
        full,
        replace(full, scenario="composite", ordered_scan=False),
    ]
