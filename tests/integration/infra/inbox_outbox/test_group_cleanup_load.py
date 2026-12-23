import asyncio
import os
from collections.abc import Iterator
from dataclasses import replace
from time import monotonic

import pytest
from dishka import AsyncContainer
from sqlalchemy import func, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.domain.event.member import GuildMemberProfileChangedDomainEvent
from src.infra.adapters.inbox_outbox.candidate import InboxCandidate
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.group_history import (
    CompactSearch,
    create_search_index,
    retire_ids,
    seed_history,
)
from tests.factories.group_search import COMMAND
from tests.fixtures.member_isolation import isolated_events
from tests.fixtures.sql_cluster import temporary_cluster

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_CRDB_CLEANUP") != "1", reason="Run with just load-crdb-cleanup"
    ),
]


@pytest.fixture(scope="module")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


async def check_claim(search: CompactSearch, *, control: bool) -> str:
    candidate = InboxCandidate(
        subscription=COMMAND,
        source_context="Collector",
        aggregate_type="DiscordObservation",
        queue_key="9999",
    )
    last = ""

    start = monotonic()
    try:
        async with search.session.begin():
            timeout = "50ms" if control else "1000ms"
            await search.session.execute(
                text(f"SET LOCAL statement_timeout = '{timeout}'")
            )
            message = await search.processor._inbox.claim(candidate)
            result = "claimed" if message is not None else "skipped"
            await search.session.rollback()
    except DBAPIError as error:
        if getattr(error.orig, "sqlstate", None) != "57014":
            raise
        result = "timeout"
        last = " ".join((error.statement or "").split())[:160]

    print(
        f"phase=cleanup_claim control={control} result={result} seconds={monotonic() - start:.4f} last={last}",
        flush=True,
    )
    return result


async def probe(
    search: CompactSearch, engine: AsyncEngine, direct: bool
) -> tuple[str, float]:
    start = monotonic()
    if direct:
        if await search.process("9999"):
            result = "committed"
        else:
            result = "claim_timeout" if search.timeouts else "skipped"
            detail = await check_claim(search, control=False)
            result += "_" + detail
    else:
        try:
            result = await search.search(engine)
        except DBAPIError as error:
            if getattr(error.orig, "sqlstate", None) != "57014":
                raise
            result = "page_timeout" if search.pages else "end_timeout"

    return result, monotonic() - start


@pytest.mark.parametrize("commit", [True, False])
@pytest.mark.parametrize(
    ("history", "direct", "terminal_only", "tail"),
    [
        (512, True, False, False),
        (512, False, False, False),
        (1, True, False, False),
        (1, True, True, False),
        (1, False, True, False),
        (1, False, True, True),
    ],
)
async def test_stalled_cleanup(
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    history: int,
    direct: bool,
    terminal_only: bool,
    tail: bool,
    commit: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    await create_search_index(migration_engine)
    await seed_history(migration_engine, history)
    events = isolated_events(replace(member_observed, guild_id="9999"), guilds=1)
    async with session.begin():
        if tail:
            await session.execute(text("UPDATE inbox_deliveries SET queue_key='99999'"))
        for item in events:
            await inbox.add(item, subscription=COMMAND)

    search = CompactSearch(
        session=session,
        processor=processor,
        strategy="index",
        size=128,
        pause_between=False,
    )
    if direct:
        await check_claim(search, control=True)

    async with (
        asyncio.timeout(30),
        migration_engine.connect() as writer,
        migration_engine.connect() as monitor,
    ):
        ids = (
            await writer.execute(
                text(
                    CompactSearch.scan
                    + " ORDER BY queue_key,event_created_at,id LIMIT 512"
                )
            )
        ).all()
        assert (
            await retire_ids(
                writer, [item.id for item in ids], terminal_only=terminal_only
            )
            == history
        )

        async with asyncio.TaskGroup() as group:
            start = monotonic()
            reader = group.create_task(probe(search, migration_engine, direct))
            await asyncio.sleep(0.15)
            waiting = list(
                await monitor.scalars(
                    text("""
                SELECT DISTINCT index_name FROM crdb_internal.cluster_locks
                WHERE database_name = current_database() AND table_name='inbox_deliveries' AND NOT granted
            """)
                )
            )
            await asyncio.sleep(max(0, 2 - (monotonic() - start)))
            early = reader.done()
            pages = search.pages
            if commit:
                await writer.commit()
            else:
                await writer.rollback()

        result, seconds = reader.result()
        print(
            f"phase=cleanup history={history} direct={direct} filtered={terminal_only} tail={tail} commit={commit} early={early} pages_before_release={pages} waiting={waiting} result={result} seconds={seconds:.4f}",
            flush=True,
        )
        if result != "committed":
            assert await search.search(migration_engine) == "committed"

        async with session.begin():
            assert (
                await session.scalar(
                    select(InboxDeliveryModel.status).where(
                        InboxDeliveryModel.event_id == events[1].event_id
                    )
                )
                == MessageStatus.PENDING
            )
            assert await session.scalar(
                text("SELECT count(*) FROM inbox_deliveries WHERE search_retired")
            ) == (history if commit else 0)

        assert await search.search(migration_engine) == "committed"
        assert await search.search(migration_engine) == "exhausted"
        async with session.begin():
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(InboxDeliveryModel)
                    .where(InboxDeliveryModel.status == MessageStatus.PROCESSED)
                )
                == history + 2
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
                await session.scalar(
                    select(func.count()).select_from(OutboxMessageModel)
                )
                == 6
            )
