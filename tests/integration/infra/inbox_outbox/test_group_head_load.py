import asyncio
import os
from collections.abc import Iterator
from dataclasses import replace
from time import monotonic
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.candidate import InboxCandidate
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.group_history import create_search_index, retire_ids, seed_history
from tests.factories.group_search import COMMAND
from tests.factories.inbox_query import Query, capture_head
from tests.fixtures.sql_cluster import temporary_cluster

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_CRDB_HEAD") != "1", reason="Run with just load-crdb-head"
    ),
]


@pytest.fixture(scope="module")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


async def measure_head(
    reader: AsyncConnection, query: Query, expected: UUID, label: str
) -> None:
    sql, params = query
    samples = []
    for _ in range(5):
        async with reader.begin():
            await reader.execute(text("SET LOCAL statement_timeout='2s'"))
            start = monotonic()
            result = await reader.exec_driver_sql(sql, params)
            samples.append(round((monotonic() - start) * 1000, 1))
            assert result.scalar_one() == expected

    async with reader.begin():
        await reader.execute(text("SET LOCAL statement_timeout='2s'"))
        result = await reader.exec_driver_sql("EXPLAIN ANALYZE " + sql, params)
        plan = " ".join(result.scalars())
    print(f"phase=head {label} ms={samples} plan={plan}", flush=True)


@pytest.mark.parametrize("history", [1, 512])
async def test_head_plan(
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    history: int,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    await create_search_index(migration_engine)
    await seed_history(migration_engine, history)
    item = replace(member_observed, guild_id="9999")
    row = InboxDeliveryModel
    async with session.begin():
        await inbox.add(item, subscription=COMMAND)
        expected = await session.scalar(
            select(row.id).where(row.event_id == item.event_id)
        )
        assert expected is not None
        ids = list(
            await session.scalars(select(row.id).where(row.event_id != item.event_id))
        )

    candidate = InboxCandidate(
        subscription=COMMAND,
        source_context=item.source_context,
        aggregate_type=item.aggregate_type,
        queue_key=item.guild_id,
    )
    original = await capture_head(session, inbox, candidate)
    forced: Query = (
        """
        SELECT id FROM inbox_deliveries@ix_inbox_partition_head
        WHERE subscription='command' AND source_context='Collector'
          AND aggregate_type='DiscordObservation' AND queue_key=$1::VARCHAR
          AND status IN ('PENDING','PROCESSING')
        ORDER BY event_created_at,id LIMIT 1
    """,
        (item.guild_id,),
    )
    plain: Query = (forced[0].replace("@ix_inbox_partition_head", ""), forced[1])

    async with (
        asyncio.timeout(60),
        migration_engine.connect() as reader,
        migration_engine.connect() as writer,
    ):
        for phase in ("before", "locked", "cleanup", "after"):
            if phase == "locked":
                await writer.execute(
                    select(row.id, row.status)
                    .where(row.id.in_(ids))
                    .with_for_update(skip_locked=True)
                )
            if phase == "cleanup":
                assert await retire_ids(writer, ids) == history
            if phase == "after":
                await writer.rollback()

            for name, query in (
                ("adapter", original),
                ("plain", plain),
                ("forced", forced),
            ):
                await measure_head(
                    reader,
                    query,
                    expected,
                    f"history={history} state={phase} query={name}",
                )
