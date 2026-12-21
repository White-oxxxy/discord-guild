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
