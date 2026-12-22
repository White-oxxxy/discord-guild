import asyncio
import os
import sys
from bisect import bisect_left
from dataclasses import replace
from pathlib import Path
from time import monotonic

import pytest
from dishka import AsyncContainer
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.observations import member_update
from tests.fixtures.sql_cluster import SqlCluster, start_proxy, stop_proxy

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_RECONNECT_TEST") != "1", reason="Run with just load-reconnect"
    ),
]


@pytest.fixture
def cockroach_url(sql_cluster: SqlCluster) -> str:
    return f"cockroachdb+asyncpg://root@127.0.0.1:{sql_cluster.port}/defaultdb"


def _times(path: Path, label: str) -> list[float]:
    if not path.exists():
        return []

    return [
        float(line.split()[1])
        for line in path.read_text().splitlines()
        if line.startswith(label + " ")
    ]


def _peak(times: list[float]) -> int:
    return max(
        (bisect_left(times, start + 0.1) - i for i, start in enumerate(times)),
        default=0,
    )


@pytest.mark.parametrize("outage", [12, 30])
@pytest.mark.parametrize("mode", ["fixed", "breaker", "short"])
async def test_reconnect_after_haproxy_restart(
    mode: str,
    outage: int,
    sql_cluster: SqlCluster,
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    tmp_path: Path,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    retry = TransactionRetry()
    row = InboxDeliveryModel
    paths = [tmp_path / f"worker-{i}.log" for i in range(6)]
    workers: list[asyncio.subprocess.Process] = []
    items: list[GuildMemberObservedIntegrationEvent] = []
    item = member_observed

    async def completed() -> int:
        async with session.begin():
            count = await session.scalar(
                select(func.count(row.id)).where(row.status == MessageStatus.PROCESSED)
            )
            assert count is not None
            return count

    try:
        async with asyncio.timeout(150):
            for path in paths:
                workers.append(
                    await asyncio.create_subprocess_exec(
                        sys.executable,
                        "-m",
                        "tests.factories.reconnect_worker",
                        str(path),
                        mode,
                    )
                )

            while not all(_times(path, "connected") for path in paths):
                assert all(worker.returncode is None for worker in workers)
                await asyncio.sleep(0.1)

            async with session.begin():
                for i in range(180):
                    item = replace(
                        member_update(item),
                        action="add",
                        user_id=str(10000 + i),
                        guild_id=str(20000 + i),
                        roles=member_observed.roles,
                        discord_profile=member_observed.discord_profile,
                        member_profile=member_observed.member_profile,
                    )
                    items.append(item)
                    await inbox.add(item, subscription=InboxSubscription.COMMAND)

            while (before := await retry.run(completed)) < 6:
                await asyncio.sleep(0.05)

            assert before < len(items)
            await migration_engine.dispose()
            await asyncio.to_thread(stop_proxy, sql_cluster)
            offline = monotonic()
            await asyncio.sleep(outage)
            restart = monotonic()
            await asyncio.to_thread(start_proxy, sql_cluster)

            while await retry.run(completed) < len(items):
                assert all(worker.returncode is None for worker in workers)
                await asyncio.sleep(0.1)

            drained = monotonic()

            while not all(
                any(t >= restart for t in _times(path, "connected")) for path in paths
            ):
                assert all(worker.returncode is None for worker in workers)
                await asyncio.sleep(0.1)
    finally:
        for worker in workers:
            if worker.returncode is None:
                worker.terminate()

        try:
            async with asyncio.timeout(35):
                await asyncio.gather(*(worker.wait() for worker in workers))
        finally:
            for worker in workers:
                if worker.returncode is None:
                    worker.kill()
                    await worker.wait()

    assert all(worker.returncode == 0 for worker in workers)

    async with session.begin():
        assert await session.scalar(select(func.sum(row.failure_count))) == 0
        assert set(await session.scalars(select(row.event_id))) == {
            item.event_id for item in items
        }
        observations = await session.scalars(select(DomainEventModel.observation_id))
        assert set(observations) == {item.observation_id for item in items}
        assert await session.scalar(
            select(func.count(OutboxMessageModel.id))
        ) == 5 * len(items)

    attempts = sorted(
        t for path in paths for t in _times(path, "attempt") if offline <= t < restart
    )
    recovered = [
        min(t for t in _times(path, "connected") if t >= restart) for path in paths
    ]
    reconnects = sorted(
        t for path in paths for t in _times(path, "attempt") if t >= restart
    )
    assert attempts
    print(
        f"mode={mode} replicas={len(paths)} before={before} deliveries={len(items)} "
        f"offline_s={restart - offline:.2f} attempts={len(attempts)} "
        f"peak_100ms={_peak(attempts)} restart_peak_100ms={_peak(reconnects)} "
        f"first_s={min(recovered) - restart:.2f} "
        f"last_s={max(recovered) - restart:.2f} drained_s={drained - restart:.2f}",
        flush=True,
    )
