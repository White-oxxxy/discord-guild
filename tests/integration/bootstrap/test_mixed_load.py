import asyncio
import json
import os
import subprocess
import sys
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from statistics import median
from time import monotonic

import pytest
from dishka import AsyncContainer
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.metrics.inbox_backlog import InboxBacklogReader
from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.member_reassessment import (
    MemberReassessmentJobModel,
    ReassessmentJobStatus,
)
from tests.factories.backlog import seed_delayed_inbox
from tests.factories.observations import member_update
from tests.fixtures.kafka import configure_processes
from tests.fixtures.member_reassessment import prepare_reassessment
from tests.fixtures.metrics import read_metrics
from tests.fixtures.node_memory import sample_nodes
from tests.fixtures.sql_cluster import SqlCluster
from tests.fixtures.taskiq import taskiq_processes

MEMORY = os.getenv("GUILD_MEMORY_PROFILE") == "1"
GC_CONTROL = os.getenv("GUILD_GC_CONTROL") == "1"

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_MIXED_LOAD") != "1", reason="Run with just load-mixed"
)


@pytest.fixture
def cockroach_url(sql_cluster: SqlCluster) -> str:
    return f"cockroachdb+asyncpg://root@127.0.0.1:{sql_cluster.port}/defaultdb"


@asynccontextmanager
async def _service(module: str) -> AsyncIterator[asyncio.subprocess.Process]:
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-m", f"src.bootstrap.{module}"
    )

    try:
        yield process
    finally:
        if process.returncode is None:
            process.terminate()
        assert await asyncio.wait_for(process.wait(), 20) == 0


def _memory(cluster: SqlCluster) -> float:
    output = subprocess.check_output(
        [
            "docker",
            "stats",
            "--no-stream",
            "--format",
            "{{.MemUsage}}",
            *(f"{cluster.project}-crdb-{node}-1" for node in range(1, 4)),
        ],
        text=True,
        timeout=10,
    )
    sizes = [line.split()[0] for line in output.splitlines()]
    assert len(sizes) == 3
    return sum(float(size[:-3]) * {"MiB": 1, "GiB": 1024}[size[-3:]] for size in sizes)


async def _nodes(
    engine: AsyncEngine, phase: str, offset: int, cluster: SqlCluster | None = None
) -> None:
    async with engine.connect() as connection:
        rows = await connection.execute(
            text("""
            SELECT node_id, address, updated_at, metrics
            FROM crdb_internal.kv_node_status ORDER BY node_id
        """)
        )

    samples = None
    if cluster is not None and sys.platform == "linux":
        samples = await asyncio.to_thread(sample_nodes, cluster.project)

    nodes = []
    for node, address, updated, metrics in rows:
        host = address.split(":")[0]
        values = json.loads(metrics) if isinstance(metrics, str) else metrics
        nodes.append(
            {
                "node": node,
                "host": host,
                **({"linux": samples.pop(host)} if samples is not None else {}),
                "updated": updated.isoformat(),
                "connections": values["sql.conns"],
                "gc": values["sys.gc.count"],
                **{
                    key: round(values[key] / 2**20, 2)
                    for key in (
                        "sys.rss",
                        "sys.go.allocbytes",
                        "sys.go.totalbytes",
                        "sys.go.heap.allocbytes",
                        "sys.go.heap.heapreleasedbytes",
                        "sys.cgo.allocbytes",
                        "sys.cgo.totalbytes",
                        "sql.mem.root.current",
                        "sql.stats.mem.current",
                    )
                },
            }
        )

    assert len(nodes) == 3
    print(json.dumps({"phase": phase, "offset": offset, "nodes": nodes}), flush=True)


async def _gc_control(engine: AsyncEngine, total: int, cluster: SqlCluster) -> None:
    await engine.dispose()
    start = monotonic()

    for offset in range(0, 1801, 5):
        await asyncio.sleep(max(0, start + offset - monotonic()))
        await _nodes(engine, "gc_control", offset, cluster)

    await _drain(engine, total)
    async with engine.connect() as connection:
        pending = await connection.scalar(
            select(func.count())
            .select_from(InboxDeliveryModel)
            .where(InboxDeliveryModel.status == MessageStatus.PENDING)
        )
        assert pending == 20_000


async def _sample(
    cluster: SqlCluster, engine: AsyncEngine, phase: str, start: float
) -> None:
    for offset in range(0, 30, 5):
        await asyncio.sleep(max(0, start + offset - monotonic()))
        if MEMORY and offset % 10 == 0:
            await _nodes(engine, phase, offset)

        memory = await asyncio.to_thread(_memory, cluster)
        print(
            f"phase={phase} elapsed={monotonic() - start:.1f} memory_mib={memory:.1f}",
            flush=True,
        )


async def _read(engine: AsyncEngine, phase: str, start: float) -> None:
    reader = InboxBacklogReader(_engine=engine)
    samples = []

    for offset in range(30):
        await asyncio.sleep(max(0, start + offset + 0.3 - monotonic()))
        before = monotonic()
        async with asyncio.timeout(5):
            await reader.read()
        samples.append((monotonic() - before) * 1000)

    print(
        f"phase={phase} p50_ms={median(samples):.2f} p95_ms={sorted(samples)[-2]:.2f} max_ms={max(samples):.2f}",
        flush=True,
    )


async def _produce(
    request: AsyncContainer, template: GuildMemberObservedIntegrationEvent, index: int
) -> None:
    session = await request.get(AsyncSession)
    inbox = await request.get(Inbox)
    guild = str(10000 + index)
    await prepare_reassessment(request, guild)

    async with session.begin():
        for offset in range(4):
            user = str(100000 + index * 4 + offset)
            event = replace(
                member_update(template),
                guild_id=guild,
                user_id=user,
                stream_position=offset + 1,
                source_key=f"session-{user}:42",
                action="add",
                roles=template.roles,
                joined_at=template.observed_at,
                discord_profile=template.discord_profile,
                member_profile=template.member_profile,
            )
            await inbox.add(event, subscription=InboxSubscription.COMMAND)


async def _drain(engine: AsyncEngine, expected: int) -> None:
    jobs = MemberReassessmentJobModel
    deliveries = InboxDeliveryModel

    async with asyncio.timeout(35):
        while True:
            async with engine.connect() as connection:
                done = await connection.scalar(
                    select(func.count())
                    .select_from(jobs)
                    .where(
                        jobs.status == ReassessmentJobStatus.COMPLETED,
                        jobs.attempts == 1,
                    )
                )
                failed = await connection.scalar(
                    select(func.count())
                    .select_from(deliveries)
                    .where(deliveries.status == MessageStatus.FAILED)
                )
                assert failed == 0
                processed = await connection.scalar(
                    select(func.count())
                    .select_from(deliveries)
                    .where(deliveries.status == MessageStatus.PROCESSED)
                )

            if done == expected and processed == expected * 8:
                return

            await asyncio.sleep(0.25)


async def _snapshot(port: int) -> tuple[float, float]:
    report = await asyncio.to_thread(read_metrics, port)

    def timestamp(name: str) -> float:
        return float(
            report.split(f"\ndiscord_guild_{name}_backlog_snapshot_timestamp_seconds ")[
                1
            ].splitlines()[0]
        )

    return timestamp("review"), timestamp("inbox")


async def _waits(
    engine: AsyncEngine, start: datetime, end: datetime
) -> list[tuple[str, int, float]]:
    async with engine.connect() as connection:
        rows = await connection.execute(
            text("""
            SELECT table_name, count(*), sum(extract(epoch FROM contention_duration))*1000
            FROM crdb_internal.transaction_contention_events
            WHERE database_name = current_database() AND collection_ts >= :start AND collection_ts < :end
            GROUP BY table_name ORDER BY table_name
        """),
            {"start": start, "end": end},
        )
        return [(name, count, float(ms)) for name, count, ms in rows]


async def _calibrate(engine: AsyncEngine) -> None:
    lock = (
        select(InboxDeliveryModel.id)
        .order_by(InboxDeliveryModel.id)
        .limit(1)
        .with_for_update()
    )
    async with engine.connect() as waiter:
        async with engine.begin() as owner:
            key = await owner.scalar(lock)
            assert key is not None
            waiting = asyncio.create_task(waiter.scalar(lock))
            await asyncio.sleep(0.35)
            assert not waiting.done()
            async with engine.connect() as observer:
                duration = await observer.scalar(
                    text("""
                    SELECT max(extract(epoch FROM duration)) * 1000
                    FROM crdb_internal.cluster_locks
                    WHERE database_name = current_database()
                        AND table_name = 'inbox_deliveries' AND NOT granted
                """)
                )
                assert duration is not None and duration > 0
                print(f"calibration_live_ms={duration:.2f}", flush=True)

        assert await asyncio.wait_for(waiting, 5) == key


async def test_mixed_load(
    sql_cluster: SqlCluster,
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    config_path: Path,
    signal_settings: TaskiqKafkaSettings,
    monkeypatch: pytest.MonkeyPatch,
    unused_tcp_port_factory: Callable[[], int],
) -> None:
    worker_port = unused_tcp_port_factory()
    exporter_port = unused_tcp_port_factory()
    configure_processes(
        config_path,
        signal_settings,
        monkeypatch,
        10,
        metrics_port=worker_port,
        interval_seconds=10,
    )
    config_path.write_text(
        config_path.read_text()
        .replace("idle_interval_ms = 50\n", "idle_interval_ms = 500\n")
        .replace("error_interval_ms = 200\n", "error_interval_ms = 2000\n")
        + f"""
[sender]
interval_ms = 100
shutdown_timeout_seconds = 2
[exporter]
port = {exporter_port}
backlog_interval_seconds = 1
"""
    )
    engine = migration_engine
    await seed_delayed_inbox(engine, 5000)
    async with engine.begin() as connection:
        await connection.execute(
            text("""
            INSERT INTO inbox_deliveries
                (id, subscription, event_id, source_context, aggregate_type,
                 queue_key, event_created_at, status, next_attempt_at)
            SELECT gen_random_uuid(), 'evidence', event_id, source_context, aggregate_type,
                   queue_key, event_created_at, status, next_attempt_at
            FROM inbox_deliveries WHERE subscription = 'command'
        """)
        )

    if MEMORY:
        for index in range(2):
            await _sample(sql_cluster, engine, f"baseline{index}", monotonic())

    total = 0
    windows: list[tuple[str, datetime, datetime]] = []
    async with (
        taskiq_processes(worker_port) as (worker, scheduler),
        _service("commands") as first,
        _service("commands") as second,
        _service("metrics_exporter") as exporter,
    ):
        for phase in ("warmup", "idle1", "mixed1", "idle2", "mixed2", "idle3"):
            async with engine.connect() as connection:
                begin = await connection.scalar(select(func.now()))
            assert begin is not None
            start = monotonic()
            async with asyncio.TaskGroup() as group:
                group.create_task(_sample(sql_cluster, engine, phase, start))
                group.create_task(_read(engine, phase, start))
                if not phase.startswith("idle"):
                    for i in range(30):
                        await asyncio.sleep(max(0, start + i - monotonic()))
                        await _produce(queue_request, member_observed, total)
                        total += 1
                await asyncio.sleep(max(0, start + 30 - monotonic()))
            await _drain(engine, total)
            assert all(
                p.returncode is None
                for p in (worker, scheduler, first, second, exporter)
            )
            async with engine.connect() as connection:
                end = await connection.scalar(select(func.now()))
            assert end is not None
            assert min(await _snapshot(exporter_port)) > begin.timestamp()
            windows.append((phase, begin, end))
            print(
                f"phase={phase} jobs={total} deliveries={total * 8} seconds={monotonic() - start:.2f}",
                flush=True,
            )

        if MEMORY:
            for index in range(2):
                await _sample(sql_cluster, engine, f"polling{index}", monotonic())

        await _calibrate(engine)
        await asyncio.sleep(10)
        async with engine.connect() as connection:
            final = await connection.scalar(select(func.now()))
        assert final is not None
        windows.append(("calibration", windows[-1][2], final))
        for phase, begin, end in windows:
            print(f"phase={phase} waits={await _waits(engine, begin, end)}", flush=True)

    if GC_CONTROL:
        await _gc_control(engine, total, sql_cluster)

    elif MEMORY:
        await engine.dispose()
        for index in range(5):
            await _sample(sql_cluster, engine, f"stopped{index}", monotonic())
