import asyncio
import os
import sys
from pathlib import Path
from time import monotonic

import pytest
from dishka import AsyncContainer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.fixtures.node_memory import node_pids
from tests.fixtures.sql_cluster import SqlCluster, start_proxy, stop_proxy

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_RECONNECT_MEMORY") != "1",
        reason="Run with just load-reconnect-memory",
    ),
]


@pytest.fixture
def cockroach_url(sql_cluster: SqlCluster) -> str:
    return f"cockroachdb+asyncpg://root@127.0.0.1:{sql_cluster.port}/defaultdb"


def memory(pids: list[int], key: str) -> list[int]:
    values = []
    for pid in pids:
        status = Path(f"/proc/{pid}/status").read_text()
        values.append(
            next(
                int(line.split()[1])
                for line in status.splitlines()
                if line.startswith(key + ":")
            )
        )
    return values


async def sessions(engine: AsyncEngine) -> set[str]:
    async with engine.connect() as conn:
        return set(
            await conn.scalars(
                text("""
            SELECT application_name FROM [SHOW CLUSTER SESSIONS]
            WHERE application_name LIKE 'guild-memory-%'
        """)
            )
        )


@pytest.mark.parametrize("restart", [True, False], ids=["restart", "control"])
async def test_session_memory(
    restart: bool,
    sql_cluster: SqlCluster,
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    tmp_path: Path,
) -> None:
    workers: list[asyncio.subprocess.Process] = []
    nodes = list(node_pids(sql_cluster.project).values())
    start = monotonic()
    previous: set[str] = set()

    async def sample(label: str, *, restarted: bool = False) -> None:
        nonlocal previous
        pids = [worker.pid for worker in workers]
        assert all(worker.returncode is None for worker in workers)
        async with asyncio.timeout(30):
            while True:
                names = await sessions(migration_engine)
                counts = [
                    sum(name.startswith(f"guild-memory-{pid}-") for name in names)
                    for pid in pids
                ]
                if all(counts) and (not restarted or previous.isdisjoint(names)):
                    break
                await asyncio.sleep(0.25)

        assert all(1 <= n <= 4 for n in counts)
        rss = memory(pids, "VmRSS")
        anon = memory(pids, "RssAnon")
        server = memory(nodes, "RssAnon")
        print(
            f"phase=memory stage={label} t={monotonic() - start:.1f} sessions={len(names)} shared={len(previous & names)} counts={counts} rss_mib={sum(rss) / 1024:.2f} anon_mib={sum(anon) / 1024:.2f} db_mib={sum(server) / 1024:.2f} workers_kib={anon} nodes_kib={server}",
            flush=True,
        )
        previous = names

    try:
        async with asyncio.timeout(480):
            for i in range(6):
                workers.append(
                    await asyncio.create_subprocess_exec(
                        sys.executable,
                        "-m",
                        "tests.factories.reconnect_worker",
                        str(tmp_path / f"memory-{i}.log"),
                        "memory",
                    )
                )

            await sample("initial")
            for i in range(3):
                await asyncio.sleep(20)
                await sample(f"before-{i}")

            for wave in range(12):
                await migration_engine.dispose()
                if not restart:
                    await asyncio.sleep(12)
                    await sample(f"control-{wave}")
                    continue

                await asyncio.to_thread(stop_proxy, sql_cluster)
                try:
                    await asyncio.sleep(4)
                finally:
                    await asyncio.to_thread(start_proxy, sql_cluster)

                await asyncio.sleep(5)
                await sample(f"recovered-{wave}", restarted=True)

            for i in range(3):
                await asyncio.sleep(20)
                await sample(f"after-{i}")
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
    async with asyncio.timeout(10):
        while await sessions(migration_engine):
            await asyncio.sleep(0.2)
    print("phase=memory stage=stopped sessions=0", flush=True)
