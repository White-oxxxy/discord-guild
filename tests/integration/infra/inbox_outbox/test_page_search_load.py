import os
from collections.abc import Iterator
from dataclasses import replace
from math import ceil
from statistics import median
from time import perf_counter

import pytest
from dishka import AsyncContainer
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.adapters.candidate_reader import (
    SQLAlchemyInboxCandidateReader,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxCandidateReader
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.barrier_guard import prepare_progress
from tests.factories.barrier_queue import add_barriers
from tests.factories.observations import member_update
from tests.factories.page_search import explain_page, page_search
from tests.factories.page_workers import page_workers, race
from tests.fixtures.sql_cluster import temporary_cluster

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_LOAD_TESTS") != "1", reason="Dedicated page search benchmark"
    ),
]

POLICIES = ("baseline", "filter", "preflight")
GROUPS = 160
COMMAND = InboxSubscription.COMMAND


@pytest.fixture(scope="module")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


def rounds(samples: int) -> Iterator[tuple[int, str]]:
    for index in range(samples + 1):
        start = index % len(POLICIES)
        for policy in POLICIES[start:] + POLICIES[:start]:
            yield index, policy


def latency(values: list[float]) -> str:
    p95 = sorted(values)[ceil(len(values) * 0.95) - 1]
    return (
        f"n={len(values)} p50={median(values):.2f} p95={p95:.2f} max={max(values):.2f}"
    )


async def measure_page(
    session: AsyncSession, reader: SQLAlchemyInboxCandidateReader, blocked: int
) -> None:
    delays: dict[str, list[float]] = {policy: [] for policy in POLICIES}

    for index, policy in rounds(40):
        with page_search(policy):
            started = perf_counter()
            async with session.begin():
                page = await reader.read_page(
                    subscription=COMMAND, blocked=None, cursor=None, size=16
                )
            elapsed = (perf_counter() - started) * 1000

        start = 1 if policy == "baseline" else blocked + 1
        assert [key.queue_key for _, key in page.heads] == [
            str(i) for i in range(start, start + 16)
        ]
        if index:
            delays[policy].append(elapsed)

    for policy in POLICIES:
        with page_search(policy):
            async with session.begin():
                summary = await explain_page(session, reader)

        assert len(summary) == (2 if policy == "preflight" else 1)
        print(
            f"\nphase=read blocked={blocked} policy={policy} {latency(delays[policy])} plan={summary}",
            flush=True,
        )


@pytest.mark.parametrize("blocked", [0, 1, 144])
async def test_page_search_cost(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    blocked: int,
) -> None:
    await prepare_progress(migration_engine)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    reader = await queue_request.get(InboxCandidateReader)
    assert isinstance(reader, SQLAlchemyInboxCandidateReader)
    item = member_observed
    added = 0

    async def enqueue(count: int) -> None:
        nonlocal item, added
        async with session.begin():
            for _ in range(count):
                added += 1
                item = replace(
                    member_update(item),
                    guild_id=str(added),
                    user_id=str(added + 10000),
                    source_key=f"session-1:{added}",
                    stream_position=101,
                    action="add",
                    roles=member_observed.roles,
                )
                await inbox.add(item, subscription=COMMAND)

    for _ in range(GROUPS // 16):
        await enqueue(16)

    if blocked:
        await add_barriers(migration_engine, 1, blocked)

    await measure_page(session, reader, blocked)
    delays: dict[str, list[float]] = {policy: [] for policy in POLICIES}
    statements: dict[str, list[int]] = {policy: [] for policy in POLICIES}
    pauses: dict[str, list[int]] = {policy: [] for policy in POLICIES}
    completed = 0

    async with page_workers(migration_engine, session, "baseline") as runners:
        for index, policy in rounds(20):
            with page_search(policy):
                async with race(runners, policy, max_completed=2) as trial:
                    await trial.stop.wait()

            completed += trial.completed
            if index:
                delays[policy].append(trial.elapsed * 1000)
                statements[policy].append(trial.statements)
                pauses[policy].append(trial.pauses)

            await enqueue(trial.completed)

    row = InboxDeliveryModel
    async with session.begin():
        pending = set(
            await session.scalars(
                select(row.queue_key).where(
                    row.status == MessageStatus.PENDING,
                    row.failure_count == 0,
                    row.next_attempt_at.is_(None),
                )
            )
        )
        assert len(pending) == GROUPS
        assert {str(i) for i in range(1, blocked + 1)} <= pending
        assert (
            await session.scalar(
                select(func.count())
                .select_from(row)
                .where(row.status == MessageStatus.PROCESSED)
            )
            == completed
        )

    for policy in POLICIES:
        print(
            f"\nphase=worker blocked={blocked} policy={policy} {latency(delays[policy])} "
            f"sql_median={median(statements[policy])} pauses_median={median(pauses[policy])}",
            flush=True,
        )
