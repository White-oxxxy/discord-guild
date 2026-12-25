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
from tests.factories.page_search import page_search
from tests.factories.position_layout import Layout, prepare_layout


@pytest.mark.parametrize("projected", [False, True])
async def test_page_equivalence(
    checkpoint_app: AsyncContainer,
    migration_engine: AsyncEngine,
    projected: bool,
) -> None:
    await prepare_layout(migration_engine, Layout.COLUMN)
    await seed_queue(migration_engine, 5, depth=3)
    await add_barriers(migration_engine, 1, 2)

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        reader = SQLAlchemyInboxCandidateReader(session)

        async def check(expected: list[str]) -> None:
            async with session.begin():
                for sub in (InboxSubscription.COMMAND, InboxSubscription.EVIDENCE):
                    for query in PageQuery:
                        with page_search("preflight", projected=projected, query=query):
                            first = await reader.read_page(
                                subscription=sub, blocked=None, cursor=None, size=16
                            )
                            assert [key.queue_key for _, key in first.heads] == expected
                            if expected:
                                rest = await reader.read_page(
                                    subscription=sub,
                                    blocked=first.heads[0][1],
                                    cursor=None,
                                    size=16,
                                )
                                assert [
                                    key.queue_key for _, key in rest.heads
                                ] == expected[1:]

        async with session.begin():
            await session.execute(
                text("""
                UPDATE inbox_deliveries SET source_context='Guild', aggregate_type='Internal'
                WHERE queue_key='5'
            """)
            )
            await session.execute(
                text("""
                UPDATE inbox_deliveries SET event_created_at=event_created_at + INTERVAL '2 seconds'
                WHERE queue_key='1' AND stream_position=101
            """)
            )
            await session.execute(
                text("""
                UPDATE kafka_quarantine SET status='admitted', admitted_event_id=(
                    SELECT event_id FROM inbox_deliveries WHERE queue_key='1'
                    AND stream_position=101 AND subscription='command'
                ) WHERE "offset"=1
            """)
            )

        await check(["1", "3", "4", "5"])

        async with session.begin():
            await session.execute(
                text("""
                UPDATE inbox_deliveries SET next_attempt_at=now()+INTERVAL '1 hour'
                WHERE queue_key='1' AND stream_position=102
            """)
            )

        await check(["3", "4", "5"])

        async with session.begin():
            await session.execute(
                text("""
                UPDATE inbox_deliveries SET next_attempt_at=NULL WHERE queue_key='1'
            """)
            )
            await session.execute(
                text("""
                UPDATE inbox_processing_barriers SET scope_key='1' WHERE scope_key='2'
            """)
            )

        await check(["2", "3", "4", "5"])

        async with session.begin():
            await session.execute(
                text("""
                UPDATE inbox_processing_barriers SET scope='stream',scope_key='',first_blocked_position=NULL
                WHERE quarantine_id=(SELECT id FROM kafka_quarantine WHERE "offset"=2)
            """)
            )

        await check(["5"])
