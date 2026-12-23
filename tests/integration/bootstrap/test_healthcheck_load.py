import asyncio
import json
import os
import subprocess
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import asyncpg
import pytest

from tests.fixtures.healthcheck import sample_healthcheck
from tests.fixtures.node_memory import node_pids, process_group
from tests.fixtures.sql_cluster import SqlCluster, _compose

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_CRDB_HEALTHCHECK") != "1",
    reason="Run with just load-crdb-healthcheck",
)


def test_before_init() -> None:
    project = f"guild-test-{uuid4().hex}"

    try:
        _compose(project, "up", "-d", "crdb-1", "crdb-2", "crdb-3")
        sleep(5)
        for host in ("crdb-1", "crdb-2", "crdb-3"):
            with pytest.raises(subprocess.CalledProcessError) as error:
                _compose(
                    project,
                    "exec",
                    "-T",
                    host,
                    "curl",
                    "-fsS",
                    "--max-time",
                    "2",
                    "http://127.0.0.1:8080/health?ready=1",
                )
            assert error.value.returncode in (7, 22, 28)
    finally:
        _compose(project, "down", "--volumes")


async def _check_sql(cluster: SqlCluster) -> None:
    connection = await asyncpg.connect(
        host="127.0.0.1",
        port=cluster.port,
        user="root",
        database="defaultdb",
        ssl=False,
        timeout=5,
    )
    try:
        assert await connection.fetchval("SELECT 1", timeout=5) == 1
    finally:
        await connection.close(timeout=5)


def _measure_memory(sql_cluster: SqlCluster) -> None:
    proc = Path("/proc")
    pids = node_pids(sql_cluster.project)
    groups = {
        host: process_group(pid, proc, Path("/sys/fs/cgroup"))
        for host, pid in pids.items()
    }
    observed = set()
    idle = set()
    start = monotonic()

    while monotonic() - start < 60:
        tick = monotonic()
        nodes = {}

        for host, pid in pids.items():
            sample = sample_healthcheck(pid, groups[host], proc)
            nodes[host] = sample

            if sample["stable"]:
                if sample["client"] is None:
                    idle.add(host)
                else:
                    observed.add(host)

        print(json.dumps({"phase": "healthcheck", "nodes": nodes}), flush=True)
        sleep(max(0, tick + 0.002 - monotonic()))

    assert observed == idle == pids.keys()


def _check_drain_and_recovery(sql_cluster: SqlCluster) -> None:
    project = sql_cluster.project
    gateway = ("exec", "-T", "crdb-3")
    query = (*gateway, "cockroach", "sql", "--insecure", "-e", "SELECT 1")
    _compose(project, *query)
    _compose(
        project,
        *gateway,
        "cockroach",
        "node",
        "drain",
        "--self",
        "--insecure",
        "--drain-wait=30s",
    )
    status = _compose(
        project,
        *gateway,
        "curl",
        "-sS",
        "--max-time",
        "2",
        "-o",
        "/dev/null",
        "-w",
        "%{http_code}",
        "http://127.0.0.1:8080/health?ready=1",
    )
    assert status == "503"

    with pytest.raises(subprocess.CalledProcessError):
        _compose(project, *query)

    for _ in range(30):
        if "Server cockroach/crdb-3 is DOWN" in _compose(
            project, "logs", "--no-color", "haproxy"
        ):
            break
        sleep(0.25)
    else:
        pytest.fail("HAProxy did not exclude the draining node")

    asyncio.run(_check_sql(sql_cluster))
    _compose(project, "restart", "--no-deps", "crdb-3", port=sql_cluster.port)
    _compose(
        project,
        "up",
        "-d",
        "--no-deps",
        "--wait",
        "--wait-timeout",
        "45",
        "crdb-3",
        port=sql_cluster.port,
    )
    _compose(project, *query)
    asyncio.run(_check_sql(sql_cluster))


def test_healthcheck_memory(sql_cluster: SqlCluster) -> None:
    asyncio.run(_check_sql(sql_cluster))
    _measure_memory(sql_cluster)
    _check_drain_and_recovery(sql_cluster)
