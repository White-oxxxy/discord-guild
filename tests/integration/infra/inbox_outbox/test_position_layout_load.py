import os
from collections.abc import Iterator
from contextlib import AsyncExitStack
from dataclasses import dataclass, field, replace
from datetime import timedelta
from math import ceil
from statistics import median
from time import perf_counter
from uuid import uuid4

import pytest
from sqlalchemy import event, make_url, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from src.infra.adapters.inbox_outbox.adapters.candidate_reader import (
    SQLAlchemyInboxCandidateReader,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from tests.factories.barrier_queue import add_barriers
from tests.factories.checkpoint import CheckpointWriter, Position, batch
from tests.factories.page_search import explain_page, page_search
from tests.factories.position_layout import Layout, prepare_layout
from tests.fixtures.checkpoint import checkpoint_container
from tests.fixtures.db import _temporary_database
from tests.fixtures.sql_cluster import temporary_cluster


@pytest.fixture(scope="module")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


@dataclass(
    slots=True,
    kw_only=True,
)
class Stand:
    engine: AsyncEngine
    writer: CheckpointWriter
    position: Position
    calls: int = 0
    deliveries: int = 0
    elapsed: list[float] = field(default_factory=list)

    def count(self, *args: object) -> None:
        self.calls += 1


def rotate(index: int) -> list[Layout]:
    layouts = list(Layout)
    start = index % len(layouts)
    return layouts[start:] + layouts[:start]


def latency(values: list[float]) -> str:
    p95 = sorted(values)[ceil(len(values) * 0.95) - 1]
    return f"n={len(values)} p50={median(values) * 1000:.2f} p95={p95 * 1000:.2f}"


async def write_batches(
    stands: dict[Layout, Stand],
    source: GuildMemberObservedIntegrationEvent,
    size: int,
    dual: bool,
) -> None:
    for stand in stands.values():
        stand.elapsed.clear()

    for index in range(44):
        start = stands[Layout.JSON].position.offset
        items = []
        for offset, item in enumerate(batch(source, start, size), start=start):
            instant = source.observed_at + timedelta(microseconds=offset)
            items.append(
                replace(
                    item,
                    guild_id=str(1 + (offset - 100) % 160),
                    stream_position=101 + (offset - 100) // 160,
                    accurate_at=instant,
                    observed_at=instant,
                    joined_at=source.observed_at if dual else None,
                )
            )

        for layout in rotate(index):
            stand = stands[layout]
            if index == 4:
                stand.calls = 0
                stand.writer.retries = 0

            started = perf_counter()
            stand.position = await stand.writer.store(stand.position, items)
            duration = perf_counter() - started
            stand.deliveries += size * (2 if dual else 1)

            if index >= 4:
                stand.elapsed.append(duration)

    for layout, stand in stands.items():
        print(
            f"\nphase=write sub={2 if dual else 1} size={size} layout={layout} {latency(stand.elapsed)} "
            f"events_s={size * len(stand.elapsed) / sum(stand.elapsed):.1f} "
            f"sql_batch={stand.calls / len(stand.elapsed):.2f} retries={stand.writer.retries}",
            flush=True,
        )


async def verify(stand: Stand) -> None:
    async with AsyncSession(stand.engine) as session:
        assert await stand.writer.read(session) == stand.position
        assert (
            await session.scalar(text("SELECT count(*) FROM inbox_messages"))
            == stand.position.offset - 100
        )
        assert (
            await session.scalar(text("SELECT count(*) FROM inbox_deliveries"))
            == stand.deliveries
        )

        if stand.writer.delivery_table is not None:
            assert (
                await session.scalar(
                    text("""
                SELECT count(*) FROM inbox_deliveries d JOIN inbox_messages m USING (event_id)
                WHERE d.stream_position IS DISTINCT FROM (m.payload->>'stream_position')::DECIMAL
            """)
                )
                == 0
            )


async def read_pages(stands: dict[Layout, Stand], blocked: int) -> None:
    for stand in stands.values():
        stand.elapsed.clear()
        if blocked:
            await add_barriers(stand.engine, 1 if blocked == 1 else 2, blocked)

    async with AsyncExitStack() as stack:
        sessions = {
            layout: await stack.enter_async_context(AsyncSession(stand.engine))
            for layout, stand in stands.items()
        }

        for index in range(32):
            for layout in rotate(index):
                session = sessions[layout]
                reader = SQLAlchemyInboxCandidateReader(session)

                with page_search("preflight", projected=layout is not Layout.JSON):
                    started = perf_counter()
                    async with session.begin():
                        page = await reader.read_page(
                            subscription=InboxSubscription.COMMAND,
                            blocked=None,
                            cursor=None,
                            size=16,
                        )
                    duration = perf_counter() - started

                assert [key.queue_key for _, key in page.heads] == [
                    str(i) for i in range(blocked + 1, blocked + 17)
                ]
                if index >= 2:
                    stands[layout].elapsed.append(duration)

        for layout, session in sessions.items():
            with page_search("preflight", projected=layout is not Layout.JSON):
                async with session.begin():
                    summaries = await explain_page(
                        session, SQLAlchemyInboxCandidateReader(session)
                    )

            print(
                f"\nphase=read blocked={blocked} layout={layout} {latency(stands[layout].elapsed)} plan={summaries[-1]}",
                flush=True,
            )


@pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Dedicated position layout comparison"
)
async def test_position_layout_cost(
    cockroach_url: str,
    member_observed: GuildMemberObservedIntegrationEvent,
    migration_engine: AsyncEngine,
) -> None:
    stands: dict[Layout, Stand] = {}
    async with AsyncExitStack() as stack:
        for layout in Layout:
            if layout is Layout.JSON:
                engine = migration_engine
            else:
                name = f"test_layout_{uuid4().hex}"
                await stack.enter_async_context(
                    _temporary_database(cockroach_url, name)
                )
                url = make_url(cockroach_url).set(database=name)
                engine = create_async_engine(url)
                stack.push_async_callback(engine.dispose)

            app = await stack.enter_async_context(checkpoint_container(engine))
            table = await prepare_layout(engine, layout)
            writer = CheckpointWriter(
                app=app, fenced=True, bulk=True, delivery_table=table
            )
            stand = Stand(engine=engine, writer=writer, position=await writer.acquire())
            stands[layout] = stand
            event.listen(engine.sync_engine, "before_cursor_execute", stand.count)
            stack.callback(
                event.remove, engine.sync_engine, "before_cursor_execute", stand.count
            )

        for dual in (False, True):
            for size in (1, 10, 50):
                await write_batches(stands, member_observed, size, dual)

        for stand in stands.values():
            await verify(stand)

        for blocked in (0, 1, 144):
            await read_pages(stands, blocked)
