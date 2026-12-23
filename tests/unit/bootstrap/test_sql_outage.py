import subprocess
from typing import Literal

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


@pytest.mark.parametrize("mode", ["reset", "drop", "stall"])
def test_restore_sql_port_on_failure(
    monkeypatch: pytest.MonkeyPatch, mode: Literal["reset", "drop", "stall"]
) -> None:
    cluster = SqlCluster(project="guild-test-" + "a" * 32, port=26258)
    values = iter(
        [f"{cluster.project}_default", "/var/run/docker/netns/abcd", "172.20.0.4"]
    )
    commands: list[list[str]] = []

    def record(command: list[str], **kwargs: object) -> None:
        commands.append(command)

    monkeypatch.setattr(sql_outage, "_inspect", lambda *_: next(values))
    monkeypatch.setattr(subprocess, "run", record)

    with (
        pytest.raises(TimeoutError),
        sql_outage.unavailable_sql_port(cluster, mode=mode),
    ):
        raise TimeoutError

    insert, delete = commands
    assert "--net=/var/run/docker/netns/abcd" in insert
    assert insert[insert.index("-j") + 1] == ("REJECT" if mode == "reset" else "DROP")
    if mode == "stall":
        assert "INPUT" in insert
        assert insert[insert.index("--sport") + 1] == "26257"
        assert insert[insert.index("-s") + 1] == "172.20.0.4"
        assert "SYN,FIN,RST" in insert
    else:
        assert "OUTPUT" in insert
        assert insert[insert.index("--dport") + 1] == "26257"
        assert insert[insert.index("-d") + 1] == "172.20.0.4"
    assert delete == ["-D" if item == "-I" else item for item in insert]


def test_restore_delay_on_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    cluster = SqlCluster(project="guild-test-" + "a" * 32, port=26258)
    values = iter(
        [f"{cluster.project}_default", "/var/run/docker/netns/abcd", "172.20.0.5"]
    )
    commands: list[list[str]] = []

    def record(command: list[str], **kwargs: object) -> None:
        commands.append(command)

    monkeypatch.setattr(sql_outage, "_inspect", lambda *_: next(values))
    monkeypatch.setattr(subprocess, "run", record)

    with (
        pytest.raises(TimeoutError),
        sql_outage.delayed_sql_responses(cluster, "crdb-3", 1300),
    ):
        raise TimeoutError

    root, delay, rule, cleanup = commands
    assert all("--net=/var/run/docker/netns/abcd" in command for command in commands)
    assert "prio" in root
    assert delay[-3:] == ["netem", "delay", "1300ms"]
    assert rule[rule.index("dst_ip") + 1] == "172.20.0.5"
    assert rule[rule.index("src_port") + 1] == "26257"
    assert rule[rule.index("tcp_flags") + 1] == "0/2"
    assert cleanup[-7:] == ["qdisc", "del", "dev", "eth0", "root", "handle", "1:"]


def test_reject_delay_outside_cluster(monkeypatch: pytest.MonkeyPatch) -> None:
    cluster = SqlCluster(project="guild-test-" + "a" * 32, port=26258)
    monkeypatch.setattr(sql_outage, "_inspect", lambda *_: "host")

    with (
        pytest.raises(AssertionError),
        sql_outage.delayed_sql_responses(cluster, "crdb-3", 1300),
    ):
        pytest.fail("Unexpected network accepted")
