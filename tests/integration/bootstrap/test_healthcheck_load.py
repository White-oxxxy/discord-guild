import json
import os
from pathlib import Path
from time import monotonic, sleep

import pytest

from tests.fixtures.healthcheck import sample_healthcheck
from tests.fixtures.node_memory import node_pids, process_group
from tests.fixtures.sql_cluster import SqlCluster


@pytest.mark.skipif(
    os.getenv("GUILD_CRDB_HEALTHCHECK") != "1",
    reason="Run with just load-crdb-healthcheck",
)
def test_healthcheck_memory(sql_cluster: SqlCluster) -> None:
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
        sleep(max(0, tick + 0.025 - monotonic()))

    assert observed == idle == pids.keys()
