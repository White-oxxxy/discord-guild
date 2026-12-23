from dishka import AsyncContainer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.infra.adapters.inbox_outbox.candidate import InboxCandidate, InboxCandidatePage


async def read_ranges(
    app: AsyncContainer, blocked: InboxCandidate
) -> InboxCandidatePage:
    selector = (await app.get(InboxSelectors)).command
    cursor = selector.cursor
    params: dict[str, object] = {
        "subscription": blocked.subscription.value,
        "source": blocked.source_context,
        "aggregate": blocked.aggregate_type,
        "key": blocked.queue_key,
        "size": selector.buffer.settings.candidate_batch_size,
    }
    bounds = ""
    if cursor is not None:
        bounds = "WHERE (event_created_at, id) <= (:end_time, :end_id)"
        params["end_time"], params["end_id"] = cursor.through
        if cursor.after is not None:
            bounds += " AND (event_created_at, id) > (:start_time, :start_id)"
            params["start_time"], params["start_id"] = cursor.after

    statement = text(
        """
        WITH candidates AS (
            SELECT source_context, aggregate_type, queue_key, event_created_at, id
            FROM inbox_deliveries@ix_inbox_partition_head
            WHERE subscription = :subscription AND status IN ('PENDING','PROCESSING')
              AND (source_context, aggregate_type, queue_key) < (:source, :aggregate, :key)
            UNION ALL
            SELECT source_context, aggregate_type, queue_key, event_created_at, id
            FROM inbox_deliveries@ix_inbox_partition_head
            WHERE subscription = :subscription AND status IN ('PENDING','PROCESSING')
              AND (source_context, aggregate_type, queue_key) > (:source, :aggregate, :key)
        ), heads AS (
            SELECT DISTINCT ON (source_context, aggregate_type, queue_key) *
            FROM candidates
            ORDER BY source_context, aggregate_type, queue_key, event_created_at, id
        )
        SELECT *, first_value(event_created_at) OVER newest AS last_time,
                  first_value(id) OVER newest AS last_id
        FROM heads
        """
        + bounds
        + """
        WINDOW newest AS (ORDER BY event_created_at DESC, id DESC)
        ORDER BY event_created_at, id
        LIMIT :size
    """
    )

    async with app() as request:
        session = await request.get(AsyncSession)
        async with session.begin():
            rows = (await session.execute(statement, params)).all()

    return InboxCandidatePage(
        through=(rows[0].last_time, rows[0].last_id) if rows else None,
        heads=tuple(
            (
                (row.event_created_at, row.id),
                InboxCandidate(
                    subscription=blocked.subscription,
                    source_context=row.source_context,
                    aggregate_type=row.aggregate_type,
                    queue_key=row.queue_key,
                ),
            )
            for row in rows
        ),
    )
