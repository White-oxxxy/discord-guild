import asyncio
import os
from collections.abc import Iterator
from dataclasses import replace
from time import monotonic
from typing import Literal

import pytest
from dishka import AsyncContainer
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.domain.event.member import GuildMemberProfileChangedDomainEvent
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.group_batch import BatchGroupSearch
from tests.factories.group_history import (
    CompactSearch,
    create_search_index,
    retire_history,
    seed_history,
)
from tests.factories.group_search import COMMAND, hold_groups, seed_groups
from tests.fixtures.member_isolation import isolated_events
from tests.fixtures.sql_cluster import temporary_cluster

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_CRDB_HISTORY") != "1", reason="Run with just load-crdb-history"
    ),
]


@pytest.fixture(scope="module")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


@pytest.mark.parametrize("history", [2048, 20480, 102400])
@pytest.mark.parametrize("compact", [False, True])
async def test_history_growth(
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    history: int,
    compact: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    if compact:
        await create_search_index(migration_engine)
    await seed_groups(migration_engine, "ranges" if compact else "index", 100, 0)
    await seed_history(migration_engine, history)
    events = isolated_events(replace(member_observed, guild_id="9999"), guilds=1)
    async with session.begin():
        for item in events:
            await inbox.add(item, subscription=COMMAND)

    if compact:
        start = monotonic()
        retired, batches = await retire_history(migration_engine)
        print(
            f"phase=history_retire history={history} retired={retired} batches={batches} seconds={monotonic() - start:.4f}",
            flush=True,
        )
        assert retired == history
        assert await retire_history(migration_engine) == (0, 1)

    search_type = CompactSearch if compact else BatchGroupSearch
    search = search_type(
        session=session,
        processor=processor,
        strategy="index",
        size=128,
        pause_between=False,
    )
    async with asyncio.timeout(180), hold_groups(migration_engine, 100):
        start = monotonic()
        result = await search.search(migration_engine)
        print(
            f"phase=history_search history={history} compact={compact} result={result} seconds={monotonic() - start:.4f} page_ms={1000 * search.page_seconds:.2f} pages={search.pages} rows={search.rows} probes={search.probes} locked={search.locked} sql={search.statements}",
            flush=True,
        )
        assert result == "committed"
        assert search.rows == (202 if compact else history + 202)
        assert search.locked == 100
        assert search.probes == 1
        async with session.begin():
            assert (
                await session.scalar(
                    select(InboxDeliveryModel.status).where(
                        InboxDeliveryModel.event_id == events[1].event_id
                    )
                )
                == MessageStatus.PENDING
            )

    assert await search.process("9999")
    async with session.begin():
        assert (
            await session.scalar(select(func.count()).select_from(InboxDeliveryModel))
            == history + 202
        )
        assert (
            await session.scalar(
                select(func.count())
                .select_from(InboxDeliveryModel)
                .where(InboxDeliveryModel.status == MessageStatus.PENDING)
            )
            == 200
        )
        changes = await session.scalars(
            select(DomainEventModel.observation_id)
            .where(
                DomainEventModel.event_type
                == GuildMemberProfileChangedDomainEvent.event_name
            )
            .order_by(DomainEventModel.aggregate_version)
        )
        assert list(changes) == [item.observation_id for item in events]
        snapshots = await session.scalars(
            select(OutboxMessageModel.payload)
            .where(OutboxMessageModel.event_type == "guild.member.snapshot")
            .order_by(OutboxMessageModel.aggregate_version)
        )
        assert [item["nickname"] for item in snapshots] == ["Alice", "member-1"]
        assert (
            await session.scalar(select(func.count()).select_from(OutboxMessageModel))
            == 6
        )


@pytest.mark.parametrize("mode", ["scan", "point", "write"])
async def test_retirement_requeue(
    mode: Literal["scan", "point", "write"],
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    await create_search_index(migration_engine)
    item = replace(member_observed, guild_id="9999")
    async with session.begin():
        await inbox.add(item, subscription=COMMAND)
        assert await inbox.get_next_pending(subscription=COMMAND) == item
        await inbox.mark_as_failed(
            item.event_id, subscription=COMMAND, retry_key="retry"
        )

    search = CompactSearch(
        session=session,
        processor=processor,
        strategy="index",
        size=128,
        pause_between=False,
    )
    row = InboxDeliveryModel
    async with session.begin():
        identity = await session.scalar(select(row.id))
        assert identity is not None

    async with migration_engine.connect() as blocker:
        if mode == "scan":
            query = "SELECT id FROM inbox_deliveries FOR UPDATE"
        elif mode == "point":
            query = "SELECT id FROM inbox_deliveries WHERE id = :id FOR UPDATE"
        else:
            query = """
                UPDATE inbox_deliveries SET status = 'PENDING', retry_key = NULL
                WHERE id = :id AND status = 'FAILED' RETURNING id
            """

        assert await blocker.scalar(text(query), {"id": identity}) == identity
        async with session.begin():
            indexes = list(
                await session.scalars(
                    text("""
                SELECT index_name FROM crdb_internal.cluster_locks
                WHERE database_name = current_database() AND table_name = 'inbox_deliveries' AND granted
            """)
                )
            )
        async with asyncio.timeout(3):
            retired, batches = await retire_history(migration_engine)
        print(
            f"phase=history_lock mode={mode} indexes={indexes} retired={retired}",
            flush=True,
        )
        assert batches == 1
        if mode == "write":
            assert retired == 0
        await blocker.rollback()

    assert await retire_history(migration_engine) == (1 - retired, 1 - retired)
    async with session.begin():
        assert await session.scalar(select(row.status)) == MessageStatus.FAILED
        assert await session.scalar(select(row.retry_key)) == "retry"
    assert await search.search(migration_engine) == "exhausted"
    async with session.begin():
        assert await inbox.requeue_failed(item.event_id, subscription=COMMAND)
        await session.rollback()
    assert await search.search(migration_engine) == "exhausted"
    async with session.begin():
        assert await inbox.requeue_waiting("retry", subscription=COMMAND)
    assert await search.search(migration_engine) == "committed"
    assert await search.search(migration_engine) == "exhausted"
    async with session.begin():
        assert (
            await session.scalar(select(InboxDeliveryModel.status))
            == MessageStatus.PROCESSED
        )
        assert (
            await session.scalar(select(func.count()).select_from(OutboxMessageModel))
            == 5
        )
