import os
from dataclasses import replace
from datetime import timedelta
from time import perf_counter

import pytest
from dishka import AsyncContainer
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.application.ports.readers.member_role.reader import MemberRoleReader
from src.domain.values.guild_role.base import RoleKey
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
    ObservedMemberRoles,
)
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.observations import member_update

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Run with just load"
)


@pytest.mark.parametrize("members", [10, 50, 100])
async def test_mass_role_deletion(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
    role_key: RoleKey,
    members: int,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    roles = await queue_request.get(MemberRoleReader)
    history = await queue_request.get(MemberHistoryReader)
    member = member_observed
    users = {str(1000 + i) for i in range(members)}

    for user in sorted(users):
        member = replace(
            member_update(member),
            user_id=user,
            action="add",
            roles=ObservedMemberRoles(role_ids=(role_observed.role_id,)),
        )

        async with session.begin():
            await inbox.add(member, subscription=InboxSubscription.COMMAND)

        assert await processor.process_next() == MessageStatus.PROCESSED

    observed_at = member.observed_at + timedelta(seconds=1)
    deletion = replace(
        role_observed,
        action="delete",
        position=None,
        name=None,
        observed_at=observed_at,
        accurate_at=observed_at,
        stream_position=member.stream_position + 1,
    )

    async with session.begin():
        assert len(await roles.active_members(role_key)) == members
        before = await history.latest_position(deletion.guild_id)
        initial = set(await session.scalars(select(OutboxMessageModel.event_id)))
        await inbox.add(deletion, subscription=InboxSubscription.COMMAND)

    statements = 0
    attempts = 0

    def count_statement(*args: object) -> None:
        nonlocal statements
        statements += 1

    def count_attempt(*args: object) -> None:
        nonlocal attempts
        attempts += 1

    engine = migration_engine.sync_engine
    event.listen(engine, "before_cursor_execute", count_statement)
    event.listen(engine, "begin", count_attempt)

    try:
        started = perf_counter()
        status = await processor.process_next()
        elapsed = perf_counter() - started
    finally:
        event.remove(engine, "before_cursor_execute", count_statement)
        event.remove(engine, "begin", count_attempt)

    assert status == MessageStatus.PROCESSED
    assert attempts >= 1
    assert statements <= 40 * attempts

    async with session.begin():
        assert await roles.active_members(role_key) == []
        through = await history.latest_position(deletion.guild_id)
        assert through == before + members
        revisions = await history.read_page(
            deletion.guild_id, after=before, through=through, limit=members
        )
        publications = (
            set(await session.scalars(select(OutboxMessageModel.event_id))) - initial
        )

    assert len(publications) == 2 * members + 1
    assert {row.event_id for row in revisions} <= publications
    assert {row.user_id for row in revisions} == users
    assert all(row.action == "role_deleted" for row in revisions)

    print(
        f"members={members} elapsed_ms={elapsed * 1000:.1f} "
        f"statements={statements} retries={attempts - 1} outbox={len(publications)}",
        flush=True,
    )
