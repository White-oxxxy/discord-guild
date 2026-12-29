import gc
import os
import tracemalloc
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from time import perf_counter

import pytest
from dishka import AsyncContainer
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session, SessionTransaction

from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.event_store.base import (
    MEMBER_HISTORY,
    AggregateType,
    EventStore,
    StreamAppend,
    StreamKey,
)
from src.domain.factories.member import MemberEventFactory
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.base import MemberKey
from src.domain.values.user import UserDiscordIdValue
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildRoleObservedIntegrationEvent,
)
from src.infra.db.models.event_store import EventSequenceEntryModel
from src.infra.db.models.member_role import ActiveMemberRoleModel
from src.infra.db.models.outbox import OutboxCounterModel, OutboxMessageModel
from tests.factories.history import observation, roles

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_ROLE_COST") != "1" or bool(os.getenv("TEST_COCKROACH_URL")),
    reason="Explicit role cost profile on temporary CockroachDB only",
)


async def assign_role(
    store: EventStore,
    member_key: MemberKey,
    role: GuildRoleObservedIntegrationEvent,
    members: int,
) -> None:
    streams = []

    for index in range(members):
        user = str(1000 + index)
        key = replace(member_key, user_id=UserDiscordIdValue(user))
        stream = StreamKey(
            aggregate_type=AggregateType.GUILD_MEMBER,
            guild_id=role.guild_id,
            entity_id=user,
        )
        member = GuildMemberAggregate(id=await store.get_or_create_stream(stream))

        for change in MemberEventFactory.from_observation(
            member, observation(key, 1), joined=True, roles=roles(role.role_id)
        ):
            member.observe(change)

        streams.append(
            StreamAppend(
                events=member.pull_events(),
                expected_version=AggregateVersion.initial(),
            )
        )

    await store.save_batch(streams)


@pytest.mark.parametrize("members", [10, 100, 501, 1001])
@pytest.mark.parametrize("trace", [False, True], ids=["duration", "memory"])
async def test_ordered_role_cost(
    queue_request: AsyncContainer,
    config_path: Path,
    member_key: MemberKey,
    role_observed: GuildRoleObservedIntegrationEvent,
    members: int,
    trace: bool,
) -> None:
    with config_path.open("a") as config:
        config.write("""
[outbox.write]
enabled = true
max_rows = 128
max_payload_bytes = 1048576
""")

    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    at = role_observed.observed_at + timedelta(seconds=2)
    deletion = replace(
        role_observed,
        action="delete",
        position=None,
        name=None,
        observed_at=at,
        accurate_at=at,
    )

    async with session.begin():
        await assign_role(store, member_key, role_observed, members)
        await inbox.add(deletion, subscription=InboxSubscription.COMMAND)

    async with session.begin():
        active = await session.scalars(select(ActiveMemberRoleModel.aggregate_id))
        assert len(active.all()) == members

    await measure(session, processor, members, trace)

    async with session.begin():
        assert await session.scalar(select(ActiveMemberRoleModel)) is None
        revisions = await session.scalars(
            select(EventSequenceEntryModel.id).where(
                EventSequenceEntryModel.sequence_name == MEMBER_HISTORY,
                EventSequenceEntryModel.position > 2 * members,
            )
        )
        ids = set(revisions)
        assert len(ids) == members

        messages = list(await session.scalars(select(OutboxMessageModel)))
        assert len(messages) == 2 * members + 1
        assert ids <= {message.event_id for message in messages}

        counters = await session.scalars(select(OutboxCounterModel.last_position))
        assert sorted(counters) == [1, 2 * members]


async def measure(
    session: AsyncSession,
    processor: InboxProcessor,
    members: int,
    trace: bool,
) -> None:
    started = 0.0
    durations = []

    def begin(_: Session, transaction: SessionTransaction) -> None:
        nonlocal started
        if transaction.parent is None:
            started = perf_counter()

    def finish(_: Session, transaction: SessionTransaction) -> None:
        if transaction.parent is None:
            durations.append(perf_counter() - started)

    if trace:
        assert not tracemalloc.is_tracing()

    gc.collect()
    target = session.sync_session
    event.listen(target, "after_transaction_create", begin)
    event.listen(target, "after_transaction_end", finish)

    if trace:
        tracemalloc.start()

    try:
        assert await processor.process_next() == MessageStatus.PROCESSED
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        if trace:
            tracemalloc.stop()

        event.remove(target, "after_transaction_create", begin)
        event.remove(target, "after_transaction_end", finish)

    assert len(durations) == 1
    result = (
        f"python_peak_mib={peak / 2**20:.3f}"
        if trace
        else f"transaction_ms={durations[0] * 1000:.1f}"
    )
    print(f"members={members} outbox={2 * members + 1} {result}", flush=True)
