import json
import os
from dataclasses import replace
from itertools import permutations
from time import monotonic
from unittest.mock import patch
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.profile.base import DiscordProfileAggregate
from src.domain.event_store.base import (
    AggregateType,
    EventStore,
    StreamAppend,
    StreamKey,
)
from src.domain.factories.member import MemberEventFactory
from src.domain.factories.profile import DiscordProfileEventFactory
from src.domain.values.member.base import MemberKey
from src.domain.values.profile.base import DiscordProfile, MemberProfile
from src.infra.adapters.event_store.adapter import SQLAlchemyEventStoreAdapter
from tests.factories.command_sql import CommandTrace, command_sql, current
from tests.factories.history import observation, profile_observation, roles
from tests.fixtures.sql_cluster import SqlCluster

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_VERSION_UPDATE") != "1",
        reason="Run with just load-version-update",
    ),
]


@pytest.fixture
def cockroach_url(sql_cluster: SqlCluster) -> str:
    return f"cockroachdb+asyncpg://root@127.0.0.1:{sql_cluster.port}/defaultdb"


async def measure(
    session: AsyncSession,
    store: EventStore,
    streams: list[StreamAppend],
    observation_id: UUID,
    variant: str,
) -> list[float]:
    adapter = SQLAlchemyEventStoreAdapter
    advance = (
        adapter._advance_mixed if variant == "values" else adapter._advance_grouped
    )
    trace = CommandTrace()

    async with session.begin():
        await session.execute(text("SELECT 1"))

        with patch.object(adapter, "_advance_batch", advance):
            token = current.set(trace)
            try:
                start = monotonic()
                if variant == "separate":
                    for stream in streams:
                        await store.save(
                            stream.events,
                            expected_version=stream.expected_version,
                            observation_id=observation_id,
                        )
                else:
                    await store.save_batch(streams, observation_id=observation_id)
                elapsed = (monotonic() - start) * 1000
            finally:
                current.reset(token)

        for stream in streams:
            identity = stream.events[0].aggregate_id
            assert (await store.get_current_agg_version(identity)).value == len(
                stream.events
            )
            assert await store.load(identity) == stream.events

        await session.rollback()

    updates = [
        ms for label, ms in trace.calls if label.endswith(".UPDATE.aggregate_streams")
    ]
    inserts = [
        ms for label, ms in trace.calls if label.endswith(".INSERT.domain_events")
    ]
    mixed = len(streams[1].events) > 1
    assert len(updates) == 1 + int(
        variant == "separate" or (variant == "grouped" and mixed)
    )
    assert len(inserts) == 1 + int(variant == "separate")
    writes = sum(".write." in label for label, _ in trace.calls)
    return [elapsed, sum(updates), sum(inserts), writes, len(trace.calls)]


@pytest.mark.parametrize("mixed", [False, True])
async def test_version_updates(
    queue_request: AsyncContainer,
    member_key: MemberKey,
    mixed: bool,
) -> None:
    store = await queue_request.get(EventStore)
    session = await queue_request.get(AsyncSession)
    async with session.begin():
        profile_id = await store.get_or_create_stream(
            StreamKey(aggregate_type=AggregateType.DISCORD_PROFILE, entity_id="22")
        )
        member_id = await store.get_or_create_stream(
            StreamKey(
                aggregate_type=AggregateType.GUILD_MEMBER, guild_id="11", entity_id="22"
            )
        )

    profile = DiscordProfileAggregate(id=profile_id)
    member = GuildMemberAggregate(id=member_id)
    observed = observation(member_key, 1)
    profile.observe(
        DiscordProfileEventFactory.from_observation(
            profile,
            replace(profile_observation(1), observation_id=observed.observation_id),
            DiscordProfile(username="alice"),
        )
    )
    for event in MemberEventFactory.from_observation(
        member,
        observed,
        joined=True,
        roles=roles("33", "44") if mixed else None,
        profile=MemberProfile(nickname="Alice") if mixed else None,
    ):
        member.observe(event)

    streams = [
        StreamAppend(
            events=profile.pull_events(), expected_version=profile.loaded_version
        ),
        StreamAppend(
            events=member.pull_events(), expected_version=member.loaded_version
        ),
    ]
    assert [len(stream.events) for stream in streams] == [1, 4 if mixed else 1]
    variants = ("separate", "grouped", "values")
    samples: dict[str, list[list[float]]] = {name: [] for name in variants}

    with command_sql(enabled=True):
        for cycle in range(11):
            for order in permutations(variants):
                for variant in order:
                    sample = await measure(
                        session, store, streams, observed.observation_id, variant
                    )
                    if cycle:
                        samples[variant].append(sample)

    for variant, results in samples.items():
        print(
            f"versions mixed={int(mixed)} variant={variant} samples={json.dumps(results)}"
        )
