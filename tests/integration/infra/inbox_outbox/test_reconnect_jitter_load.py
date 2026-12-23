import asyncio
import os
import sys
from bisect import bisect_left
from collections.abc import Iterator
from pathlib import Path
from statistics import median
from time import monotonic

import pytest
from dishka import AsyncContainer
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.fixtures.member_isolation import isolated_events
from tests.fixtures.sql_cluster import (
    SqlCluster,
    start_proxy,
    stop_proxy,
    temporary_cluster,
)

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_RECONNECT_JITTER") != "1",
        reason="Run with just load-reconnect-jitter",
    ),
]


@pytest.fixture(scope="module")
def jitter_cluster() -> Iterator[SqlCluster]:
    with temporary_cluster() as cluster:
        yield cluster


@pytest.fixture
def cockroach_url(jitter_cluster: SqlCluster) -> str:
    return f"cockroachdb+asyncpg://root@127.0.0.1:{jitter_cluster.port}/defaultdb"


def times(path: Path, label: str, since: float = 0) -> list[float]:
    if not path.exists():
        return []
    return [
        float(line.split()[1])
        for line in path.read_text().splitlines()
        if line.startswith(label + " ") and float(line.split()[1]) >= since
    ]


def peak(times: list[float]) -> int:
    ordered = sorted(times)
    return max(
        (bisect_left(ordered, t + 0.1) - i for i, t in enumerate(ordered)), default=0
    )


def p95(values: list[float]) -> float:
    return sorted(values)[(95 * len(values) - 1) // 100]


@pytest.mark.parametrize("mode", ["baseline", "jitter"])
async def test_reconnect_jitter(
    mode: str,
    jitter_cluster: SqlCluster,
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    tmp_path: Path,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    row = InboxDeliveryModel
    paths = [tmp_path / f"worker-{i}.log" for i in range(6)]
    workers: list[asyncio.subprocess.Process] = []
    outages = (4, 8, 12, 12, 8, 4)
    size = 24
    items = isolated_events(member_observed, guilds=size * len(outages))[::2]
    latencies: list[float] = []
    peaks: list[int] = []
    last: list[float] = []

    try:
        async with asyncio.timeout(360):
            for i, path in enumerate(paths):
                workers.append(
                    await asyncio.create_subprocess_exec(
                        sys.executable,
                        "-m",
                        "tests.factories.reconnect_worker",
                        str(path),
                        mode,
                        str(i + 1),
                    )
                )

            while not all(times(p, "connected") for p in paths):
                assert all(worker.returncode is None for worker in workers)
                await asyncio.sleep(0.1)

            for wave, outage in enumerate(outages):
                batch = items[wave * size : (wave + 1) * size]
                async with session.begin():
                    for item in batch:
                        await inbox.add(item, subscription=InboxSubscription.COMMAND)
                    await session.execute(
                        update(row)
                        .where(row.event_id.in_([item.event_id for item in batch]))
                        .values(next_attempt_at=text("now() + INTERVAL '3 seconds'"))
                    )

                await migration_engine.dispose()
                await asyncio.to_thread(stop_proxy, jitter_cluster)
                offline = monotonic()
                try:
                    await asyncio.sleep(outage)
                finally:
                    restart = monotonic()
                    await asyncio.to_thread(start_proxy, jitter_cluster)

                ready = monotonic()
                async with asyncio.timeout(45):
                    while True:
                        assert all(worker.returncode is None for worker in workers)
                        commits = [
                            t - restart
                            for path in paths
                            for t in times(path, "committed", restart)
                        ]
                        recovered = [
                            times(path, "connected", restart) for path in paths
                        ]
                        if len(commits) >= size and all(recovered):
                            break
                        await asyncio.sleep(0.1)

                assert len(commits) == size
                attempts = [
                    t for path in paths for t in times(path, "attempt", offline)
                ]
                reconnects = [t for t in attempts if t >= restart]
                probes = sum(len(times(path, "probe", offline)) for path in paths)
                assert probes >= len(paths)
                peaks.append(peak(reconnects))
                last.append(max(group[0] for group in recovered) - restart)
                latencies.extend(commits)
                print(
                    f"phase=jitter mode={mode} wave={wave} outage={outage} ready={ready - restart:.3f} offline_attempts={len(attempts) - len(reconnects)} attempts={len(reconnects)} peak={peaks[-1]} probes={probes} last_pool={last[-1]:.3f} first={min(commits):.3f} p95={p95(commits):.3f} last={max(commits):.3f}",
                    flush=True,
                )
                await asyncio.sleep(1)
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
    assert sum(len(times(p, "committed")) for p in paths) == len(items)
    async with session.begin():
        assert await session.scalar(
            select(func.count())
            .select_from(row)
            .where(row.status == MessageStatus.PROCESSED)
        ) == len(items)
        assert await session.scalar(select(func.sum(row.failure_count))) == 0
        assert set(await session.scalars(select(DomainEventModel.observation_id))) == {
            item.observation_id for item in items
        }
        assert await session.scalar(
            select(func.count()).select_from(OutboxMessageModel)
        ) == 5 * len(items)

    print(
        f"phase=jitter_summary mode={mode} deliveries={len(latencies)} median_peak={median(peaks)} max_peak={max(peaks)} median_last_pool={median(last):.3f} median={median(latencies):.3f} p95={p95(latencies):.3f}",
        flush=True,
    )
