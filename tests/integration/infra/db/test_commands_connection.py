import asyncio
from contextlib import AsyncExitStack
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from asyncpg import UndefinedObjectError
from dishka import AsyncContainer
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.circuit_breaker.breaker import CircuitBreakerSkipped
from src.infra.adapters.circuit_breaker.state import CircuitState
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.inbox_outbox.processors.resilient import (
    InboxCircuitBreaker,
    ResilientInboxProcessor,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.exception import DatabaseConnectionTimeoutException
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.fixtures.commands_connection import SetupTrace, configure_commands, ping


async def test_only_commands_require_inbox_schema(
    migration_engine: AsyncEngine,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configure_commands(config_path)
    trace = SetupTrace()
    trace.attach(monkeypatch)

    async with (
        create_container(process="worker") as worker,
        create_container(process="exporter") as exporter,
        create_container(process="commands") as commands,
    ):
        for app in (worker, exporter):
            assert await ping(await app.get(AsyncEngine)) == 1

        assert not trace.attempts
        engine = await commands.get(AsyncEngine)

        with pytest.raises(UndefinedObjectError):
            await ping(engine)

        assert len(trace.attempts) == 1 and trace.attempts[0].is_closed()

        await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")
        assert len(trace.attempts) == 1
        assert await ping(engine) == 1
        assert await ping(engine) == 1
        assert len(trace.attempts) == 2

    assert all(conn.is_closed() for conn in trace.attempts)


@pytest.mark.migrated_queue(reuse_schema=True)
async def test_cancel_half_open_setup_and_recover_pool(
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configure_commands(config_path)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)

    async with session.begin():
        await inbox.add(member_observed, subscription=InboxSubscription.COMMAND)
        identity = await session.scalar(select(InboxDeliveryModel.id))
        assert identity is not None

    trace = SetupTrace(blocked_id=identity)
    trace.attach(monkeypatch)

    async with (
        asyncio.timeout(35),
        create_container(process="commands") as app,
        migration_engine.connect() as blocker,
        migration_engine.connect() as observer,
    ):
        engine = await app.get(AsyncEngine)
        breaker = await app.get(InboxCircuitBreaker)

        async def check() -> int:
            return await ping(engine)

        await blocker.execute(
            text("UPDATE inbox_deliveries SET status='PROCESSING' WHERE id=:id"),
            {"id": identity},
        )

        for _ in range(breaker.settings.failure_threshold):
            with pytest.raises(DatabaseConnectionTimeoutException):
                await breaker.run(check)

        assert breaker.state == CircuitState.OPEN
        pause = await breaker.run(check)
        assert isinstance(pause, CircuitBreakerSkipped)
        await asyncio.sleep(pause.retry_after_seconds + 0.01)

        async with asyncio.TaskGroup() as group:
            probe = group.create_task(breaker.run(check))
            while not await observer.scalar(
                text("""
                SELECT count(*) FROM crdb_internal.cluster_locks
                WHERE database_name=current_database()
                  AND table_name='inbox_deliveries' AND NOT granted
                """)
            ):
                await observer.rollback()
                await asyncio.sleep(0.02)

            assert breaker.state == CircuitState.HALF_OPEN
            assert isinstance(await breaker.run(check), CircuitBreakerSkipped)
            probe.cancel()

        assert probe.cancelled()
        assert breaker.state == CircuitState.OPEN
        assert len(trace.attempts) == breaker.settings.failure_threshold + 1
        assert all(conn.is_closed() for conn in trace.attempts)

        await blocker.rollback()
        trace.blocked_id = None
        pause = await breaker.run(check)
        assert isinstance(pause, CircuitBreakerSkipped)
        await asyncio.sleep(pause.retry_after_seconds + 0.01)

        assert await breaker.run(check) == 1
        assert breaker.state == CircuitState.CLOSED
        assert breaker.probes == 2

        async with AsyncExitStack() as stack:
            for _ in range(3):
                connection = await stack.enter_async_context(engine.connect())
                assert await connection.scalar(text("SELECT 1")) == 1

        assert len(trace.attempts) == breaker.settings.failure_threshold + 4

    assert all(conn.is_closed() for conn in trace.attempts)


@pytest.mark.migrated_queue(reuse_schema=True)
async def test_first_command_and_empty_poll_reuse_prepared_connection(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configure_commands(config_path)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)

    async with session.begin():
        await inbox.add(member_observed, subscription=InboxSubscription.COMMAND)

    trace = SetupTrace()
    trace.attach(monkeypatch)

    async with create_container(process="commands") as app:
        for expected in (MessageStatus.PROCESSED, None):
            async with app() as scope:
                processor = await scope.get(ResilientInboxProcessor[InboxProcessor])
                assert await processor.process_next(delay_ms=2000) == expected

            assert len(trace.attempts) == 1

    assert trace.attempts[0].is_closed()

    async with session.begin():
        assert (
            await session.scalar(select(InboxDeliveryModel.status))
            == MessageStatus.PROCESSED
        )
        assert set(await session.scalars(select(DomainEventModel.observation_id))) == {
            member_observed.observation_id
        }


async def test_commands_require_outbox_type_before_checkout(
    migration_engine: AsyncEngine,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configure_commands(config_path)
    trace = SetupTrace()
    trace.attach(monkeypatch)

    async with migration_engine.begin() as connection:
        await connection.execute(
            text("CREATE TYPE inbox_message_status AS ENUM ('PENDING')")
        )

    async with create_container(process="commands") as app:
        engine = await app.get(AsyncEngine)

        with pytest.raises(UndefinedObjectError, match="outbox_message_status"):
            await ping(engine)

        assert len(trace.attempts) == 1 and trace.attempts[0].is_closed()

        async with migration_engine.begin() as connection:
            await connection.execute(
                text("CREATE TYPE outbox_message_status AS ENUM ('PENDING')")
            )

        assert await ping(engine) == 1
        assert len(trace.attempts) == 2

    assert all(conn.is_closed() for conn in trace.attempts)
