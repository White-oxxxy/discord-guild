import subprocess

import pytest

from tests.fixtures import sql_outage
from tests.fixtures.sql_cluster import SqlCluster


@pytest.mark.parametrize("network", ["host", "bridge", "unrelated_default"])
def test_reject_unexpected_network(
    monkeypatch: pytest.MonkeyPatch, network: str
) -> None:
    cluster = SqlCluster(project="guild-test-" + "a" * 32, port=26258)
    monkeypatch.setattr(sql_outage, "_inspect", lambda *_: network)

    with pytest.raises(AssertionError), sql_outage.unavailable_sql_port(cluster):
        pytest.fail("Unexpected network accepted")


def test_restore_sql_port_on_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    cluster = SqlCluster(project="guild-test-" + "a" * 32, port=26258)
    values = iter(
        [f"{cluster.project}_default", "/var/run/docker/netns/abcd", "172.20.0.4"]
    )
    commands: list[list[str]] = []

    def record(command: list[str], **kwargs: object) -> None:
        commands.append(command)

    monkeypatch.setattr(sql_outage, "_inspect", lambda *_: next(values))
    monkeypatch.setattr(subprocess, "run", record)

    with pytest.raises(TimeoutError), sql_outage.unavailable_sql_port(cluster):
        raise TimeoutError

    insert, delete = commands
    assert "--net=/var/run/docker/netns/abcd" in insert
    assert insert[insert.index("--dport") + 1] == "26257"
    assert insert[insert.index("-d") + 1] == "172.20.0.4"
    assert delete == ["-D" if item == "-I" else item for item in insert]
