from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine


async def seed_backlog_events(engine: AsyncEngine) -> None:
    stream = text("""
        INSERT INTO aggregate_streams
            (aggregate_id, aggregate_type, stream_key, current_version)
        VALUES (gen_random_uuid(), 'benchmark', 'queues', 1200)
    """)
    events = text("""
        INSERT INTO domain_events
            (aggregate_id, aggregate_version, event_id, event_type,
             schema_version, created_at, payload)
        SELECT aggregate_id, n, gen_random_uuid(), 'benchmark', 1, now(), '{}'
        FROM aggregate_streams CROSS JOIN generate_series(1, 1200) AS ids(n)
    """)

    async with engine.begin() as connection:
        await connection.execute(stream)
        await connection.execute(events)


async def add_backlog_jobs(
    engine: AsyncEngine,
    start: int,
    stop: int,
    *,
    completed: bool,
    delayed: bool = False,
) -> None:
    for table, source in (
        ("member_reassessment_jobs", "result_event_id"),
        ("member_reevaluation_jobs", "opening_event_id"),
    ):
        statement = text(f"""
            INSERT INTO {table} ({source}, trigger_event_id, status, next_attempt_at)
            SELECT a.event_id, b.event_id,
                CASE WHEN :delayed THEN 'pending'
                     WHEN :completed THEN 'completed'
                     WHEN b.aggregate_version % 10 = 0 THEN 'manual'
                     WHEN b.aggregate_version % 10 = 1 THEN 'failed'
                     ELSE 'pending' END,
                CASE WHEN :delayed OR b.aggregate_version % 10 IN (2, 3)
                     THEN now() + INTERVAL '1 day'
                     ELSE now() - INTERVAL '1 hour' END
                    + b.aggregate_version * INTERVAL '1 second'
            FROM domain_events AS a CROSS JOIN domain_events AS b
            WHERE a.aggregate_version BETWEEN :first AND :last
              AND b.aggregate_version > 200
        """)

        for offset in range(start, stop, 5):
            async with engine.begin() as connection:
                await connection.execute(
                    statement,
                    dict(
                        first=offset + 1,
                        last=min(offset + 5, stop),
                        completed=completed,
                        delayed=delayed,
                    ),
                )


async def seed_delayed_inbox(engine: AsyncEngine, groups: int) -> None:
    messages = text("""
        INSERT INTO inbox_messages
            (event_id, event_type, aggregate_id, aggregate_type, payload,
             source_context, event_created_at)
        SELECT CAST(lpad(CAST(n AS STRING), 32, '0') AS UUID),
            'benchmark', CAST(n AS STRING), 'DiscordObservation', '{}',
            'Collector', TIMESTAMPTZ '2020-01-01' + n * INTERVAL '1 second'
        FROM generate_series(:first, :last) AS ids(n)
    """)
    deliveries = text("""
        INSERT INTO inbox_deliveries
            (id, subscription, event_id, source_context, aggregate_type,
             queue_key, event_created_at, status, next_attempt_at)
        SELECT gen_random_uuid(), 'command',
            CAST(lpad(CAST(n AS STRING), 32, '0') AS UUID),
            'Collector', 'DiscordObservation', CAST(1000 + n // 2 AS STRING),
            TIMESTAMPTZ '2020-01-01' + n * INTERVAL '1 second', 'PENDING',
            CASE WHEN n % 2 = 0 THEN now() + INTERVAL '1 day' END
        FROM generate_series(:first, :last) AS ids(n)
    """)

    for offset in range(0, groups * 2, 5000):
        batch = dict(first=offset, last=min(offset + 5000, groups * 2) - 1)

        async with engine.begin() as connection:
            await connection.execute(messages, batch)
            await connection.execute(deliveries, batch)
