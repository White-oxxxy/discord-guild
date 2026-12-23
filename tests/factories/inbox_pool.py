from dataclasses import dataclass, field, replace
from time import monotonic

import pytest
from asyncpg import Connection
from dishka import AsyncContainer
from sqlalchemy import event, text
from sqlalchemy.engine import AdaptedConnection
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.candidate import InboxCandidate
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.config_loader import load_config
from src.infra.db.factory import CockroachEngineFactory
from src.infra.db.settings import CockroachSettings
from tests.factories.group_search import COMMAND


@dataclass(
    slots=True,
    kw_only=True,
)
class PoolProbe:
    prepare: bool
    fail_once: bool = False
    connections: list[Connection] = field(default_factory=list)
    setup: list[float] = field(default_factory=list)
    sql: int = 0

    def count(self, *args: object) -> None:
        self.sql += 1

    def connect(self, dbapi: AdaptedConnection, record: object) -> None:
        connection: Connection = dbapi.driver_connection
        assert all(previous is not connection for previous in self.connections)
        self.connections.append(connection)
        if self.prepare:
            dbapi.run_async(self.initialize)

    async def initialize(self, connection: Connection) -> None:
        start = monotonic()
        try:
            if self.fail_once:
                self.fail_once = False
                await connection.fetchval(
                    "SELECT $1::missing_inbox_enum", "PENDING", timeout=2
                )
            result = await self.read_status(connection)
            assert result == "PENDING"
            self.setup.append((monotonic() - start) * 1000)
        except BaseException:
            connection.terminate()
            raise

    async def read_status(self, connection: Connection) -> object:
        return await connection.fetchval(
            "SELECT $1::inbox_message_status", "PENDING", timeout=2
        )

    def engine(self) -> AsyncEngine:
        settings = replace(
            load_config(CockroachSettings, "cockroach"), pool_size=2, max_overflow=1
        )
        engine = CockroachEngineFactory(_settings=settings).create()
        event.listen(engine.sync_engine, "connect", self.connect)
        event.listen(engine.sync_engine, "before_cursor_execute", self.count)
        return engine


async def deliver(
    app: AsyncContainer,
    item: GuildMemberObservedIntegrationEvent,
) -> tuple[int, float]:
    candidate = InboxCandidate(
        subscription=COMMAND,
        source_context=item.source_context,
        aggregate_type=item.aggregate_type,
        queue_key=item.guild_id,
    )
    for limit in (50, 300):
        async with app() as scope:
            session = await scope.get(AsyncSession)
            processor = await scope.get(InboxProcessor)
            async with session.begin():
                await session.execute(text(f"SET LOCAL statement_timeout='{limit}ms'"))
                start = monotonic()
                try:
                    message = await processor._inbox.claim(candidate)
                except DBAPIError as error:
                    if limit != 50 or getattr(error.orig, "sqlstate", None) != "57014":
                        raise
                    await session.rollback()
                    continue

                elapsed = (monotonic() - start) * 1000
                assert message is not None
                assert message == item
                await session.execute(text("SET LOCAL statement_timeout='0'"))
                assert (
                    await processor._process_event(message) == MessageStatus.PROCESSED
                )
            return limit, elapsed

    pytest.fail("No delivery committed")
