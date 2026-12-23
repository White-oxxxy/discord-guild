import asyncio
import os
from collections.abc import Iterator
from dataclasses import replace
from typing import ClassVar

import pytest
from dishka import AsyncContainer
from sqlalchemy import func, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.candidate import InboxCandidate
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.group_batch import BatchGroupSearch
from tests.factories.group_history import (
    CompactSearch,
    create_search_index,
    retire_ids,
    seed_history,
)
from tests.factories.group_search import COMMAND, seed_groups
from tests.fixtures.member_isolation import isolated_events
from tests.fixtures.sql_cluster import temporary_cluster

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_CRDB_FALLBACK") != "1",
        reason="Run with just load-crdb-fallback",
    ),
]


@pytest.fixture(scope="module")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


class ActiveSearch(BatchGroupSearch):
    scan: ClassVar[str] = """
        SELECT queue_key,event_created_at,id
        FROM inbox_deliveries@ix_inbox_partition_head
        WHERE subscription='command' AND source_context='Collector'
          AND aggregate_type='DiscordObservation'
          AND status IN ('PENDING','PROCESSING')
    """


async def bounded_search(
    primary: CompactSearch, active: ActiveSearch, budget: float
) -> str:
    timer = asyncio.timeout(budget)
    try:
        async with timer:
            for search in (primary, active):
                try:
                    end = await search._end()
                    position = None
                    skip = False
                    while end is not None:
                        keys, position, skip = await search._batch(position, end, skip)
                        for key in keys:
                            candidate = InboxCandidate(
                                subscription=COMMAND,
                                source_context="Collector",
                                aggregate_type="DiscordObservation",
                                queue_key=key,
                            )
                            search.probes += 1
                            async with search.session.begin():
                                await search.session.execute(
                                    text("SET LOCAL statement_timeout='300ms'")
                                )
                                message = await search.processor._inbox.claim(candidate)
                                if message is None:
                                    continue

                                timer.reschedule(None)
                                assert key == "9999"
                                await search.session.execute(
                                    text("SET LOCAL statement_timeout='0'")
                                )
                                assert (
                                    await search.processor._process_event(message)
                                    == MessageStatus.PROCESSED
                                )
                            return "committed"

                        if position is None or position >= end:
                            break

                    return "busy" if search is active or search.locked else "exhausted"
                except DBAPIError as error:
                    if (
                        timer.when() is None
                        or getattr(error.orig, "sqlstate", None) != "57014"
                    ):
                        raise
            return "busy"
    except TimeoutError:
        if not timer.expired():
            raise
        return "budget"


@pytest.mark.parametrize(
    ("groups", "mode", "budget", "expected"),
    [
        (17, "processing", 2.0, "committed"),
        (100, "processing", 2.0, "committed"),
        (100, "processed", 2.0, "busy"),
        (17, "processed", 0.7, "budget"),
        (0, "empty", 2.0, "exhausted"),
    ],
)
async def test_bounded_fallback(
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    groups: int,
    mode: str,
    budget: float,
    expected: str,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    await create_search_index(migration_engine)
    primary = CompactSearch(
        session=session,
        processor=processor,
        strategy="index",
        bound_end=True,
        size=31,
        pause_between=False,
    )
    active = ActiveSearch(
        session=session,
        processor=processor,
        strategy="ranges",
        bound_end=True,
        size=31,
        pause_between=False,
    )
    if mode == "empty":
        assert await bounded_search(primary, active, budget) == expected
        return

    await seed_groups(migration_engine, "ranges", groups, 0)
    await seed_history(migration_engine, 1)
    events = isolated_events(replace(member_observed, guild_id="9999"), guilds=1)
    row = InboxDeliveryModel
    async with session.begin():
        for item in events:
            await inbox.add(item, subscription=COMMAND)
        identity = await session.scalar(
            select(row.id).where(row.status == MessageStatus.PROCESSED)
        )
        assert identity is not None

    async with (
        asyncio.timeout(30),
        migration_engine.connect() as blocker,
        migration_engine.connect() as writer,
    ):
        changed = await blocker.execute(
            text("""
            UPDATE inbox_deliveries SET status=CAST(:status AS inbox_message_status)
            WHERE id IN (SELECT DISTINCT ON (queue_key) id FROM inbox_deliveries
                WHERE status='PENDING' AND queue_key<'9999'
                ORDER BY queue_key,event_created_at,id) RETURNING id
        """),
            dict(status=mode.upper()),
        )
        assert len(changed.all()) == groups
        assert await retire_ids(writer, [identity]) == 1
        loop = asyncio.get_running_loop()
        start = loop.time()
        result = await bounded_search(primary, active, budget)
        seconds = loop.time() - start
        print(
            f"phase=fallback groups={groups} mode={mode} budget={budget} result={result} seconds={seconds:.4f} pages={active.pages} locked={active.locked} probes={active.probes}",
            flush=True,
        )
        assert result == expected
        if result == "committed":
            assert active.pages > 1 and active.locked == groups and active.probes == 1

        await blocker.rollback()
        await writer.rollback()

    async with session.begin():
        assert (
            await session.scalar(
                select(func.count())
                .select_from(row)
                .where(row.queue_key < "9999", row.status == MessageStatus.PENDING)
            )
            == 2 * groups
        )
        assert (
            await session.scalar(
                select(row.status).where(row.event_id == events[1].event_id)
            )
            == MessageStatus.PENDING
        )
        assert await session.scalar(
            select(func.count()).select_from(OutboxMessageModel)
        ) == (5 if result == "committed" else 0)

    if result != "committed":
        assert await primary.process("9999", timeout_ms=300)
    assert await primary.process("9999", timeout_ms=300)
    async with session.begin():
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
