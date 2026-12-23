import asyncio
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from time import monotonic
from typing import Literal

from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from src.infra.adapters.inbox_outbox.candidate import InboxCandidate
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from tests.factories.backlog import seed_delayed_inbox

type Strategy = Literal["ranges", "catalog", "index"]

COMMAND = InboxSubscription.COMMAND


async def seed_groups(
    engine: AsyncEngine, strategy: Strategy, busy: int, idle: int
) -> None:
    if strategy == "catalog":
        async with engine.begin() as conn:
            await conn.execute(
                text("""
                CREATE TABLE inbox_groups (
                    subscription STRING NOT NULL, source_context STRING NOT NULL,
                    aggregate_type STRING NOT NULL, queue_key STRING NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    PRIMARY KEY (subscription, source_context, aggregate_type, queue_key)
                )
            """)
            )
    elif strategy == "index":
        async with engine.begin() as conn:
            await conn.execute(
                text("""
                CREATE INDEX ix_group_history ON inbox_deliveries
                (subscription, source_context, aggregate_type, queue_key, event_created_at, id)
            """)
            )

    await seed_delayed_inbox(engine, busy + idle)
    async with engine.begin() as conn:
        await conn.execute(text("UPDATE inbox_deliveries SET next_attempt_at = NULL"))
        if idle:
            await conn.execute(
                text("""
                UPDATE inbox_deliveries SET status = 'PROCESSED', processed_at = now()
                WHERE queue_key >= :start
            """),
                {"start": str(1000 + busy)},
            )
        if strategy == "catalog":
            await conn.execute(
                text("""
                INSERT INTO inbox_groups (subscription, source_context, aggregate_type, queue_key)
                SELECT DISTINCT subscription, source_context, aggregate_type, queue_key
                FROM inbox_deliveries
            """)
            )


@asynccontextmanager
async def hold_groups(engine: AsyncEngine, busy: int) -> AsyncIterator[None]:
    async with engine.connect() as conn:
        identities = (
            await conn.scalars(
                text("""
            SELECT DISTINCT ON (queue_key) id FROM inbox_deliveries
            WHERE status = 'PENDING' AND queue_key < '9999'
            ORDER BY queue_key, event_created_at, id
        """)
            )
        ).all()
    assert len(identities) == busy

    writers = create_async_engine(engine.url, pool_size=busy, max_overflow=0)
    try:
        async with AsyncExitStack() as stack:
            for identity in identities:
                conn = await stack.enter_async_context(writers.connect())
                changed = await conn.scalar(
                    text("""
                    UPDATE inbox_deliveries SET status = 'PROCESSED', processed_at = now()
                    WHERE id = :id AND status = 'PENDING' RETURNING id
                """),
                    {"id": identity},
                )
                assert changed == identity
            await asyncio.sleep(1.2)
            yield
    finally:
        await writers.dispose()


@dataclass(
    slots=True,
    kw_only=True,
)
class GroupSearch:
    session: AsyncSession
    processor: InboxProcessor
    strategy: Strategy
    statements: int = 0
    pages: int = 0
    probes: int = 0
    timeouts: int = 0
    pauses: int = 0
    page_seconds: float = 0

    def count(self, *args: object) -> None:
        self.statements += 1

    async def page(self, after: str, *, historical: bool = False) -> list[str]:
        table = {
            "ranges": "inbox_deliveries@ix_inbox_partition_head",
            "catalog": "inbox_groups",
            "index": "inbox_deliveries@ix_group_history",
        }[self.strategy]
        active = (
            "AND status IN ('PENDING','PROCESSING')"
            if self.strategy == "ranges"
            else ""
        )
        query = text(f"""
            SELECT DISTINCT queue_key FROM {table}
            WHERE subscription='command' AND source_context='Collector'
              AND aggregate_type='DiscordObservation' AND queue_key > :after {active}
            ORDER BY queue_key LIMIT 16
        """)
        start = monotonic()
        self.pages += 1
        try:
            async with self.session.begin():
                if historical:
                    await self.session.execute(
                        text("SET TRANSACTION AS OF SYSTEM TIME '-1s'")
                    )
                else:
                    await self.session.execute(
                        text("SET LOCAL statement_timeout = '500ms'")
                    )
                return list(await self.session.scalars(query, {"after": after}))
        finally:
            self.page_seconds += monotonic() - start

    async def process(self, key: str, *, timeout_ms: int = 50) -> bool:
        candidate = InboxCandidate(
            subscription=COMMAND,
            source_context="Collector",
            aggregate_type="DiscordObservation",
            queue_key=key,
        )
        self.probes += 1
        try:
            async with self.session.begin():
                await self.session.execute(
                    text(f"SET LOCAL statement_timeout = '{timeout_ms}ms'")
                )
                message = await self.processor._inbox.claim(candidate)
                if message is None:
                    return False

                await self.session.execute(text("SET LOCAL statement_timeout = '0'"))
                assert key == "9999"
                assert (
                    await self.processor._process_event(message)
                    == MessageStatus.PROCESSED
                )
        except DBAPIError as error:
            if getattr(error.orig, "sqlstate", None) != "57014":
                raise
            statement = " ".join((error.statement or "").split())
            print(
                f"phase=cleanup_timeout ms={timeout_ms} sql={statement[:450]}",
                flush=True,
            )
            self.timeouts += 1
            return False
        return True

    async def search(self, engine: AsyncEngine, after: str = "") -> str:
        event.listen(engine.sync_engine, "before_cursor_execute", self.count)
        try:
            for _ in range(10):
                for _ in range(8):
                    try:
                        keys = await self.page(after)
                    except DBAPIError as error:
                        if getattr(error.orig, "sqlstate", None) != "57014":
                            raise
                        return "page_timeout"
                    for key in keys:
                        if await self.process(key):
                            return "committed"
                        after = key
                    if len(keys) < 16:
                        return "exhausted"
                self.pauses += 1
                await asyncio.sleep(0.5)
            return "limit"
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", self.count)
