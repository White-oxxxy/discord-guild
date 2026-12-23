import os
import socket
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from time import sleep
from uuid import uuid4

import pytest


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SqlCluster:
    project: str
    port: int


def _compose(project: str, *args: str, port: int = 0) -> str:
    return subprocess.check_output(
        [
            "docker",
            "compose",
            "-p",
            project,
            "-f",
            "docker_compose/cluster.yaml",
            "--profile",
            "cluster",
            *args,
        ],
        env={**os.environ, "COCKROACH_PORT": str(port)},
        text=True,
        timeout=150,
    ).strip()


@pytest.fixture
def sql_cluster() -> Iterator[SqlCluster]:
    with temporary_cluster() as cluster:
        yield cluster


@contextmanager
def temporary_cluster() -> Iterator[SqlCluster]:
    project = f"guild-test-{uuid4().hex}"

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    try:
        _compose(project, "up", "-d", "--wait", "--wait-timeout", "120", port=port)
        endpoint = _compose(project, "port", "haproxy", "26257")

        yield SqlCluster(project=project, port=int(endpoint.rsplit(":", 1)[1]))
    finally:
        _compose(project, "down", "--volumes")


def stop_gateway(cluster: SqlCluster, gateway: str) -> None:
    assert gateway in {"crdb-1", "crdb-2", "crdb-3"}
    _compose(cluster.project, "kill", gateway)

    for _ in range(30):
        logs = _compose(cluster.project, "logs", "--no-color", "haproxy")

        if f"Server cockroach/{gateway} is DOWN" in logs:
            return

        sleep(0.25)

    pytest.fail(f"HAProxy did not exclude {gateway}")


def stop_proxy(cluster: SqlCluster) -> None:
    _compose(cluster.project, "kill", "haproxy", port=cluster.port)


def start_proxy(cluster: SqlCluster) -> None:
    _compose(
        cluster.project,
        "up",
        "-d",
        "--no-deps",
        "--no-recreate",
        "--wait",
        "--wait-timeout",
        "45",
        "haproxy",
        port=cluster.port,
    )
    endpoint = _compose(cluster.project, "port", "haproxy", "26257")
    assert endpoint == f"127.0.0.1:{cluster.port}"
