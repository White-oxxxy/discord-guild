import asyncio
from dataclasses import replace
from unittest.mock import AsyncMock, patch

import pytest
from asyncpg import (
    Connection,
    ConnectionDoesNotExistError,
    StatementCompletionUnknownError,
)
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import (
    BarrierPageReader,
    Quarantine,
)
from src.infra.adapters.inbox_outbox.processors.barriers import BarrierReconciler
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildRoleObservedIntegrationEvent,
)
from src.infra.db.availability import DatabaseFailure, DatabaseFailureClassifier
from src.infra.db.models.directory import DirectoryProgressModel
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from src.infra.db.session import WriteSession
from tests.factories.quarantine_record import admit_observation


@pytest.mark.parametrize("committed", [True, False])
@pytest.mark.parametrize("disconnect", [True, False])
async def test_unknown_release_commit_is_resolved_by_the_next_scan(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    role_observed: GuildRoleObservedIntegrationEvent,
    committed: bool,
    disconnect: bool,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    reader = await queue_request.get(BarrierPageReader)
    reconciler = await queue_request.get(BarrierReconciler)
    event = replace(role_observed, stream_position=1)
    stop = asyncio.Event()

    async with session.begin():
        await inbox.add(event, subscription=InboxSubscription.COMMAND)
        entry = await admit_observation(quarantine, event)

    assert await commands.process_next() is MessageStatus.PROCESSED

    facts = select(DomainEventModel.event_id)
    messages = select(OutboxMessageModel.event_id)
    revision = select(DirectoryProgressModel.barrier_revision)
    barrier = select(InboxProcessingBarrierModel.quarantine_id)

    async with session.begin():
        original = set(await session.scalars(facts))
        published = set(await session.scalars(messages))
        assert original and published
        assert await session.scalar(revision) == 2

    cached = AsyncMock(spec=BarrierPageReader)
    cached.read_page.return_value = await reader.read_page(cursor=None, size=16)
    worker = replace(reconciler, _reader=cached)
    execute = Connection.execute
    commits = 0

    async def interrupt(
        connection: Connection, query: str, *args: object, timeout: float | None = None
    ) -> str:
        nonlocal commits

        if query != "COMMIT;":
            return await execute(connection, query, *args, timeout=timeout)

        commits += 1
        await execute(
            connection, query if committed else "ROLLBACK;", *args, timeout=timeout
        )

        if disconnect:
            connection.terminate()
            raise ConnectionDoesNotExistError(
                "connection was closed in the middle of operation"
            )

        raise StatementCompletionUnknownError("statement completion unknown")

    with patch.object(Connection, "execute", interrupt):
        if disconnect:
            with pytest.raises(DBAPIError) as raised:
                await worker.process_page(cursor=None, size=16, stop=stop)

            assert (
                DatabaseFailureClassifier.classify(raised.value)
                is DatabaseFailure.UNAVAILABLE
            )
        else:
            assert await worker.process_page(cursor=None, size=16, stop=stop) is None

    assert commits == 1

    async with migration_engine.connect() as observer:
        assert await observer.scalar(revision) == (3 if committed else 2)
        assert await observer.scalar(barrier) == (None if committed else entry.id)

    for _ in range(2):
        assert await reconciler.process_page(cursor=None, size=16, stop=stop) is None

    assert await commands.process_next() is None

    async with session.begin():
        assert await session.scalar(revision) == 3
        assert await session.scalar(barrier) is None
        assert await quarantine.get(entry.id) == entry
        assert set(await session.scalars(facts)) == original
        assert set(await session.scalars(messages)) == published
