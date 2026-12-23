import asyncio
import os
from collections.abc import Iterator
from dataclasses import replace
from time import monotonic

import pytest
from dishka import AsyncContainer
from sqlalchemy import func, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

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
from tests.factories.group_search import (
    COMMAND,
    GroupSearch,
    Strategy,
    hold_groups,
    seed_groups,
)
from tests.fixtures.member_isolation import isolated_events
from tests.fixtures.sql_cluster import temporary_cluster

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_CRDB_GROUPS") != "1" and os.getenv("GUILD_CRDB_BATCH") != "1",
        reason="Run with just load-crdb-groups or load-crdb-batch",
    ),
]


@pytest.fixture(scope="module")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


def _cases() -> list[tuple[Strategy, int, int, int, bool]]:
    if os.getenv("GUILD_CRDB_BATCH") == "1":
        return [
            ("index", 100, 1024, 0, True),
            ("index", 100, 1024, 32, True),
            ("index", 100, 1024, 32, False),
            ("index", 100, 1024, 128, False),
            ("index", 100, 0, 31, False),
            ("index", 100, 1024, 127, False),
            ("index", 1, 0, 128, False),
            ("index", 10, 1024, 128, False),
            ("index", 100, 1024, 128, False),
            ("index", 100, 1024, 128, False),
        ]

    strategies: tuple[Strategy, ...] = ("ranges", "catalog", "index")
    return [
        (strategy, busy, idle, 0, True)
        for strategy in strategies
        for idle in (0, 1024)
        for busy in (1, 10, 100)
    ]


@pytest.mark.parametrize(("strategy", "busy", "idle", "size", "pause"), _cases())
async def test_group_search(
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    strategy: Strategy,
    busy: int,
    idle: int,
    size: int,
    pause: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    await seed_groups(migration_engine, strategy, busy, idle)
    if size == 127:
        async with session.begin():
            await session.execute(
                text("""
                UPDATE inbox_deliveries
                SET queue_key = CAST(1000 + ((CAST(queue_key AS INT) - 1000) * 11) % 1124 AS STRING)
            """)
            )

    events = isolated_events(replace(member_observed, guild_id="9999"), guilds=1)
    async with session.begin():
        for item in events:
            await inbox.add(item, subscription=COMMAND)
            if strategy == "catalog":
                await session.execute(
                    text("""
                    INSERT INTO inbox_groups (subscription, source_context, aggregate_type, queue_key)
                    VALUES ('command','Collector','DiscordObservation','9999')
                    ON CONFLICT DO NOTHING
                """)
                )

    search = (
        BatchGroupSearch(
            session=session,
            processor=processor,
            strategy=strategy,
            size=size,
            pause_between=pause,
        )
        if size
        else GroupSearch(session=session, processor=processor, strategy=strategy)
    )
    row = InboxDeliveryModel
    cached = []
    if strategy == "ranges":
        async with session.begin():
            cached = (
                await session.execute(
                    text("""
                SELECT DISTINCT ON (queue_key) queue_key, id
                FROM inbox_deliveries@ix_inbox_partition_head
                WHERE subscription='command' AND source_context='Collector'
                  AND aggregate_type='DiscordObservation' AND status IN ('PENDING','PROCESSING')
                ORDER BY queue_key, event_created_at, id LIMIT 16
            """)
                )
            ).all()

    async with asyncio.timeout(120), hold_groups(migration_engine, busy):
        after = ""
        if strategy == "ranges":
            probe = create_async_engine(
                migration_engine.url,
                connect_args={"server_settings": {"statement_timeout": "500ms"}},
            )
            try:
                async with AsyncSession(probe) as observer:
                    cold_search = GroupSearch(
                        session=observer, processor=processor, strategy=strategy
                    )
                    await observer.connection()
                    await observer.rollback()
                    start = monotonic()
                    try:
                        await cold_search.page("", historical=True)
                        cold = "read"
                    except DBAPIError as error:
                        if getattr(error.orig, "sqlstate", None) != "57014":
                            raise
                        cold = "timeout"
                    print(
                        f"phase=groups_cold busy={busy} idle={idle} result={cold} seconds={monotonic() - start:.4f}",
                        flush=True,
                    )
            finally:
                await probe.dispose()

        start = monotonic()
        if cached:
            async with session.begin():
                available = set(
                    await session.scalars(
                        select(row.id)
                        .where(row.id.in_([item.id for item in cached]))
                        .with_for_update(skip_locked=True)
                    )
                )
                await session.rollback()
            for item in cached:
                if item.id in available:
                    break
                after = item.queue_key
            assert after == str(999 + min(busy, 16))
            search.statements += 1
        if size == 127:
            async with session.begin():
                await session.execute(
                    text("""
                    UPDATE inbox_deliveries SET next_attempt_at = now() + INTERVAL '1 hour'
                    WHERE event_id = :target
                """),
                    {"target": events[0].event_id},
                )
            empty = BatchGroupSearch(
                session=session,
                processor=processor,
                strategy=strategy,
                size=size,
                pause_between=False,
            )
            empty_start = monotonic()
            assert await empty.search(migration_engine) == "exhausted"
            print(
                f"phase=groups_empty seconds={monotonic() - empty_start:.4f} pages={empty.pages} probes={empty.probes} locked={empty.locked} sql={empty.statements}",
                flush=True,
            )
            assert empty.probes == 0
            assert empty.locked == busy
            async with session.begin():
                await session.execute(
                    text("""
                    UPDATE inbox_deliveries SET next_attempt_at = NULL
                    WHERE event_id = :target
                """),
                    {"target": events[0].event_id},
                )
            start = monotonic()

        result = await search.search(migration_engine, after)
        print(
            f"phase=groups size={size} pause={pause} strategy={strategy} busy={busy} idle={idle} result={result} seconds={monotonic() - start:.4f} page_ms={1000 * search.page_seconds:.2f} pages={search.pages} probes={search.probes} timeouts={search.timeouts} pauses={search.pauses} sql={search.statements}",
            flush=True,
        )
        if isinstance(search, BatchGroupSearch):
            print(
                f"phase=groups_batch rows={search.rows} locked={search.locked} turns={search.turns}",
                flush=True,
            )
            assert search.locked == busy
            assert search.probes == 1
            assert search.timeouts == 0
            assert search.rows == 2 * (busy + idle + 1)

        if result == "committed":
            async with session.begin():
                assert (
                    await session.scalar(
                        select(row.status).where(row.event_id == events[0].event_id)
                    )
                    == MessageStatus.PROCESSED
                )
                assert (
                    await session.scalar(
                        select(row.status).where(row.event_id == events[1].event_id)
                    )
                    == MessageStatus.PENDING
                )
        else:
            assert strategy == "ranges" and busy > 16 and result == "page_timeout"

    if result != "committed":
        assert await search.process("9999")
    assert await search.process("9999")
    async with session.begin():
        assert (
            await session.scalar(
                select(func.count())
                .select_from(row)
                .where(row.status == MessageStatus.PENDING)
            )
            == busy * 2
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
