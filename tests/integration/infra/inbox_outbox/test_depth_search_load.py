import os
from collections.abc import Iterator
from math import ceil
from statistics import median
from time import perf_counter

import pytest
from dishka import AsyncContainer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.adapters.candidate_reader import (
    SQLAlchemyInboxCandidateReader,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from tests.factories.barrier_queue import add_barriers, seed_queue
from tests.factories.depth_search import PageQuery
from tests.factories.page_search import explain_page, page_search
from tests.factories.position_layout import Layout, prepare_layout
from tests.fixtures.sql_cluster import temporary_cluster


@pytest.fixture(scope="module")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


async def compare(
    session: AsyncSession, depth: int, barriers: int, blocked: int
) -> None:
    reader = SQLAlchemyInboxCandidateReader(session)
    variants = [
        (query, projected) for query in PageQuery for projected in (False, True)
    ]
    delays: dict[tuple[PageQuery, bool], list[float]] = {key: [] for key in variants}
    expected = [str(i) for i in range(blocked + 1, blocked + 17)]

    for index in range(26):
        start = index % len(variants)
        for query, projected in variants[start:] + variants[:start]:
            with page_search("preflight", projected=projected, query=query):
                started = perf_counter()
                async with session.begin():
                    page = await reader.read_page(
                        subscription=InboxSubscription.COMMAND,
                        blocked=None,
                        cursor=None,
                        size=16,
                    )
                elapsed = (perf_counter() - started) * 1000

            assert [key.queue_key for _, key in page.heads] == expected
            if index >= 2:
                delays[query, projected].append(elapsed)

    for (query, projected), times in delays.items():
        key = f"depth={depth} barriers={barriers} blocked={blocked} query={query} projected={int(projected)}"
        with page_search("preflight", projected=projected, query=query):
            async with session.begin():
                plans = await explain_page(session, reader, trace=key)

        p95 = sorted(times)[ceil(len(times) * 0.95) - 1]
        print(
            f"\nphase=depth {key} n={len(times)} p50={median(times):.2f} p95={p95:.2f} plan={plans[-1]}",
            flush=True,
        )


@pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Dedicated queue depth comparison"
)
@pytest.mark.parametrize("depth", [1, 8, 34])
async def test_depth_search(
    checkpoint_app: AsyncContainer,
    migration_engine: AsyncEngine,
    depth: int,
) -> None:
    await prepare_layout(migration_engine, Layout.COLUMN)
    await seed_queue(migration_engine, 160, depth=depth)
    await add_barriers(migration_engine, 1, 1)

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        await compare(session, depth, barriers=1, blocked=1)

        await add_barriers(migration_engine, 2, 144)
        await compare(session, depth, barriers=144, blocked=144)

        async with session.begin():
            await session.execute(
                text("""
                UPDATE inbox_processing_barriers SET first_blocked_position=1000
                WHERE scope_key <> '1'
            """)
            )

        await compare(session, depth, barriers=144, blocked=1)
