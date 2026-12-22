import asyncio
import os
import signal
import sys
from collections.abc import Iterator
from dataclasses import replace
from math import ceil
from pathlib import Path
from time import monotonic
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.directory import DirectoryObservationModel
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.observations import member_update
from tests.fixtures.sql_cluster import temporary_cluster

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Run with just load-reclaim"
)


@pytest.fixture(scope="session")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


COMPARE = os.getenv("GUILD_COMPARE_RECLAIM") == "1"
SUBSCRIPTIONS = (InboxSubscription.COMMAND, InboxSubscription.EVIDENCE)
CASES = [
    (subscription, scenario, "continue")
    for scenario in ("success", "timeout", "crash")
    for subscription in SUBSCRIPTIONS
]

if COMPARE:
    CASES = [
        (subscription, scenario, policy)
        for scenario in ("crash", "timeout")
        for subscription in SUBSCRIPTIONS
        for policy in (
            ("pause", "continue")
            if subscription == InboxSubscription.COMMAND
            else ("continue", "pause")
        )
    ]


@pytest.mark.parametrize(("subscription", "scenario", "policy"), CASES)
async def test_reclaim_after_rollback(
    queue_request: AsyncContainer,
    config_path: Path,
    member_observed: GuildMemberObservedIntegrationEvent,
    scenario: str,
    policy: str,
    subscription: InboxSubscription,
) -> None:
    folder = config_path.parent
    with config_path.open("a") as config:
        config.write("""
[inbox]
idle_interval_ms = 500
error_interval_ms = 2000
query_timeout_delay_ms = 10000
shutdown_timeout_seconds = 5
""")

    joined = (
        member_observed.observed_at
        if subscription == InboxSubscription.EVIDENCE
        else None
    )
    head = replace(member_observed, joined_at=joined)
    follower = replace(member_update(head), joined_at=joined)
    healthy = replace(
        head,
        event_id=uuid4(),
        guild_id="99",
        user_id="88",
        observation_id=uuid4(),
        source_key="session-2:1",
    )
    healthy = replace(healthy, aggregate_id=str(healthy.observation_id))
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)

    async with session.begin():
        for item in (head, follower):
            await inbox.add(item, subscription=subscription)

    workers: list[asyncio.subprocess.Process] = []

    async def wait(name: str) -> None:
        async with asyncio.timeout(35):
            while not (folder / name).exists():
                assert workers[0].returncode is None
                await asyncio.sleep(0.01)

    try:
        for role in ("first", "owner"):
            workers.append(
                await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-m",
                    "tests.factories.inbox_reclaim_worker",
                    str(folder),
                    role,
                    str(head.event_id),
                    scenario,
                    policy,
                    stdout=asyncio.subprocess.PIPE,
                )
            )

        await wait("rollback")

        async with session.begin():
            await inbox.add(healthy, subscription=subscription)

        sent = monotonic()
        (folder / "start-owner").touch()
        await wait("held")
        (folder / "defer").touch()
        await wait("first-skipped")

        if COMPARE:
            await asyncio.sleep(3.2 if scenario == "crash" else 4.2)
            assert (folder / str(healthy.event_id)).exists()

        if scenario != "success":
            await wait(str(healthy.event_id))

        assert not (folder / str(follower.event_id)).exists()
        released = monotonic()

        if scenario == "crash":
            workers[1].kill()
            assert await workers[1].wait() == -signal.SIGKILL
        else:
            (folder / "release").touch()

        await wait(str(head.event_id))
        await wait(str(follower.event_id))
        await wait(str(healthy.event_id))
    finally:
        for worker in workers:
            if worker.returncode is None:
                worker.terminate()

        try:
            async with asyncio.timeout(8):
                logs = await asyncio.gather(
                    *(worker.communicate() for worker in workers)
                )
        finally:
            for worker in workers:
                if worker.returncode is None:
                    worker.kill()
                    await worker.wait()

        for output, _ in logs:
            print(output.decode(), flush=True)

    assert workers[0].returncode == 0
    assert scenario == "crash" or workers[1].returncode == 0
    lines = [output.decode().splitlines() for output, _ in logs]
    records = [
        (kind, identity, float(at))
        for log in lines
        for line in log
        if line.startswith(("enter ", "done ", "saved ", "skipped "))
        for kind, identity, at in [line.split()]
    ]
    completed = {key: at for kind, key, at in records if kind == "done"}
    attempts = [
        at for kind, key, at in records if kind == "enter" and key == str(head.event_id)
    ]
    assert len(attempts) >= (2 if scenario == "success" else 3)
    skipped_at = next(at for kind, _, at in records if kind == "skipped")
    healthy_at = completed[str(healthy.event_id)]
    empty = [
        (float(at), int(queries))
        for line in lines[0]
        if line.startswith(f"empty {subscription.value} ")
        for _, _, at, queries in [line.split()]
        if healthy_at < float(at) < released
    ]

    if COMPARE:
        assert len([at for at in attempts if at < released]) == 2
        assert 0 < len(empty) <= ceil((released - healthy_at) / 0.5)
        assert all(b[0] - a[0] >= 0.49 for a, b in zip(empty, empty[1:], strict=False))

    if scenario != "success":
        assert completed[str(healthy.event_id)] < released
    assert completed[str(head.event_id)] <= completed[str(follower.event_id)]
    assert sum(kind == "done" for kind, _, _ in records) == 3

    if scenario == "success":
        assert any(line.startswith(f"done {head.event_id} ") for line in lines[1])

    if scenario == "timeout":
        saved_at = next(at for kind, _, at in records if kind == "saved")
        assert (folder / "owner-saved").exists()
        assert max(attempts) - saved_at >= 9.5

    async with session.begin():
        deliveries = (await session.scalars(select(InboxDeliveryModel))).all()
        assert len(deliveries) == 3
        assert all(
            item.status == MessageStatus.PROCESSED
            and item.failure_count == 0
            and item.next_attempt_at is None
            for item in deliveries
        )
        assert set(
            await session.scalars(select(DirectoryObservationModel.event_id))
        ) == {head.event_id, follower.event_id, healthy.event_id}

        for model in (DomainEventModel, OutboxMessageModel):
            persisted = {
                str(key) for key in await session.scalars(select(model.event_id))
            }

            for log in lines:
                attempts_written = [
                    set(line.split()[1:])
                    for line in log
                    if line.startswith(model.__tablename__)
                ]
                assert attempts_written
                committed = any(
                    line.startswith(f"done {head.event_id} ") for line in log
                )

                for index, before in enumerate(attempts_written):
                    if (
                        model is DomainEventModel
                        or subscription == InboxSubscription.COMMAND
                    ):
                        assert before

                    if committed and index == len(attempts_written) - 1:
                        assert before <= persisted
                    else:
                        assert persisted.isdisjoint(before)

    print(
        f"case={scenario} subscription={subscription.value} policy={policy} attempts={len(attempts)} "
        f"after_skip_ms={(healthy_at - skipped_at) * 1000:.1f} empty={len(empty)} "
        f"empty_queries={sum(queries for _, queries in empty)} "
        f"healthy_s={completed[str(healthy.event_id)] - sent:.3f} "
        f"recovery_s={completed[str(head.event_id)] - released:.3f}",
        flush=True,
    )
