from typing import ClassVar
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.group_batch import BatchGroupSearch, Position


class CompactSearch(BatchGroupSearch):
    scan: ClassVar[str] = """
        SELECT queue_key, event_created_at, id
        FROM inbox_deliveries@ix_search_candidates
        WHERE subscription='command' AND source_context='Collector'
          AND aggregate_type='DiscordObservation'
          AND (NOT search_retired OR status IN ('PENDING','PROCESSING'))
    """


async def create_search_index(engine: AsyncEngine) -> None:
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "ALTER TABLE inbox_deliveries ADD COLUMN search_retired BOOL NOT NULL DEFAULT false"
            )
        )
    async with engine.begin() as conn:
        await conn.execute(
            text("""
            CREATE INDEX ix_search_candidates ON inbox_deliveries
                (subscription, source_context, aggregate_type, queue_key, event_created_at, id)
            WHERE NOT search_retired OR status IN ('PENDING','PROCESSING')
        """)
        )


async def seed_history(engine: AsyncEngine, count: int) -> None:
    for offset in range(0, count, 2048):
        params = dict(start=offset, stop=min(count, offset + 2048) - 1)
        async with engine.begin() as conn:
            await conn.execute(
                text("""
                INSERT INTO inbox_messages
                    (event_id,event_type,aggregate_id,aggregate_type,payload,source_context,event_created_at)
                SELECT CAST(lpad(CAST(1000000+n AS STRING),32,'0') AS UUID),
                    'benchmark', CAST(n AS STRING), 'DiscordObservation','{}','Collector',
                    TIMESTAMPTZ '2019-01-01' + n * INTERVAL '1 second'
                FROM generate_series(:start,:stop) AS ids(n)
            """),
                params,
            )
            await conn.execute(
                text("""
                INSERT INTO inbox_deliveries
                    (id,subscription,event_id,source_context,aggregate_type,queue_key,
                     event_created_at,status,processed_at)
                SELECT gen_random_uuid(), 'command',
                    CAST(lpad(CAST(1000000+n AS STRING),32,'0') AS UUID),
                    'Collector','DiscordObservation',CAST(1100 + n % 1024 AS STRING),
                    TIMESTAMPTZ '2019-01-01' + n * INTERVAL '1 second','PROCESSED',now()
                FROM generate_series(:start,:stop) AS ids(n)
            """),
                params,
            )


async def terminal_ids(conn: AsyncConnection, ids: list[UUID]) -> list[UUID]:
    row = InboxDeliveryModel
    statement = select(row.id).where(
        row.id.in_(ids),
        row.status.in_((MessageStatus.PROCESSED, MessageStatus.FAILED)),
    )

    return list(await conn.scalars(statement))


async def retire_ids(
    conn: AsyncConnection, ids: list[UUID], *, terminal_only: bool = False
) -> int:
    row = InboxDeliveryModel
    statement = select(row.id, row.status).where(row.id.in_(ids))

    if terminal_only:
        statement = statement.where(
            row.status.in_((MessageStatus.PROCESSED, MessageStatus.FAILED))
        )

    locked = await conn.execute(statement.with_for_update(skip_locked=True))
    terminal = [
        item.id
        for item in locked
        if item.status in (MessageStatus.PROCESSED, MessageStatus.FAILED)
    ]
    if terminal:
        changed = await conn.execute(
            text("""
            UPDATE inbox_deliveries SET search_retired = true
            WHERE id = ANY(CAST(:ids AS UUID[])) AND NOT search_retired
              AND status IN ('PROCESSED','FAILED') RETURNING id
        """),
            dict(ids=terminal),
        )
        return len(changed.all())

    return 0


async def retire_history(engine: AsyncEngine) -> tuple[int, int]:
    cursor: Position | None = None
    retired = 0
    batches = 0
    async with engine.connect() as conn:
        end = (
            await conn.execute(
                text(
                    CompactSearch.scan
                    + " ORDER BY queue_key DESC,event_created_at DESC,id DESC LIMIT 1"
                )
            )
        ).first()
        await conn.rollback()
        if end is None:
            return 0, 0

        while True:
            params: dict[str, object] = dict(
                last=end.queue_key, until=end.event_created_at, end_id=end.id
            )
            sql = (
                CompactSearch.scan
                + " AND (queue_key,event_created_at,id) <= (:last,:until,:end_id)"
            )
            if cursor is not None:
                sql += " AND (queue_key,event_created_at,id) > (:key,:at,:identity)"
                params.update(key=cursor[0], at=cursor[1], identity=cursor[2])

            async with conn.begin():
                items = (
                    await conn.execute(
                        text(sql + " ORDER BY queue_key,event_created_at,id LIMIT 512"),
                        params,
                    )
                ).all()
                if not items:
                    break
                batches += 1
                retired += await retire_ids(conn, [item.id for item in items])

            last = items[-1]
            cursor = (last.queue_key, last.event_created_at, last.id)
            if len(items) < 512:
                break
    return retired, batches
