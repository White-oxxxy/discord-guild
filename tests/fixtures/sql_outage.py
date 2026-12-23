import re
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from ipaddress import IPv4Address
from typing import Literal

from tests.fixtures.sql_cluster import SqlCluster


def _inspect(container: str, template: str) -> str:
    return subprocess.check_output(
        ["docker", "inspect", "--format", template, container],
        text=True,
        timeout=5,
    ).strip()


@contextmanager
def unavailable_sql_port(
    cluster: SqlCluster,
    *,
    host: str = "crdb-3",
    mode: Literal["reset", "drop", "stall"] = "reset",
) -> Iterator[None]:
    assert re.fullmatch(r"guild-test-[0-9a-f]{32}", cluster.project)
    proxy = f"{cluster.project}-haproxy-1"
    assert host in {"crdb-1", "crdb-2", "crdb-3"}
    gateway = f"{cluster.project}-{host}-1"
    network = f"{cluster.project}_default"
    assert _inspect(proxy, "{{.HostConfig.NetworkMode}}") == network

    namespace = _inspect(proxy, "{{.NetworkSettings.SandboxKey}}")
    assert re.fullmatch(r"/var/run/docker/netns/[0-9a-f]+", namespace)
    address = IPv4Address(
        _inspect(
            gateway, '{{(index .NetworkSettings.Networks "' + network + '").IPAddress}}'
        )
    )
    command = ["sudo", "-n", "nsenter", f"--net={namespace}", "iptables", "-w", "3"]
    if mode == "stall":
        rule = [
            "INPUT",
            "-p",
            "tcp",
            "-s",
            str(address),
            "--sport",
            "26257",
            "--tcp-flags",
            "SYN,FIN,RST",
            "NONE",
            "-m",
            "length",
            "--length",
            "61:65535",
            "-j",
            "DROP",
        ]
    else:
        rule = ["OUTPUT", "-p", "tcp", "-d", str(address), "--dport", "26257"]
        if mode == "drop":
            rule.extend(["-j", "DROP"])
        else:
            rule.extend(["-j", "REJECT", "--reject-with", "tcp-reset"])

    subprocess.run([*command, "-I", *rule], check=True, timeout=5)
    try:
        yield
    finally:
        subprocess.run([*command, "-D", *rule], check=True, timeout=5)


@contextmanager
def delayed_sql_responses(
    cluster: SqlCluster, host: str, milliseconds: int
) -> Iterator[None]:
    assert re.fullmatch(r"guild-test-[0-9a-f]{32}", cluster.project)
    assert host in {"crdb-1", "crdb-2", "crdb-3"}
    assert milliseconds in (1300, 4500)
    gateway = f"{cluster.project}-{host}-1"
    proxy = f"{cluster.project}-haproxy-1"
    network = f"{cluster.project}_default"
    assert _inspect(gateway, "{{.HostConfig.NetworkMode}}") == network
    namespace = _inspect(gateway, "{{.NetworkSettings.SandboxKey}}")
    assert re.fullmatch(r"/var/run/docker/netns/[0-9a-f]+", namespace)
    address = IPv4Address(
        _inspect(
            proxy, '{{(index .NetworkSettings.Networks "' + network + '").IPAddress}}'
        )
    )

    def tc(*args: str) -> None:
        subprocess.run(
            ["sudo", "-n", "nsenter", f"--net={namespace}", "tc", *args],
            check=True,
            timeout=5,
        )

    tc(
        "qdisc",
        "add",
        "dev",
        "eth0",
        "root",
        "handle",
        "1:",
        "prio",
        "priomap",
        *(["0"] * 16),
    )
    try:
        tc(
            "qdisc",
            "add",
            "dev",
            "eth0",
            "parent",
            "1:3",
            "handle",
            "30:",
            "netem",
            "delay",
            f"{milliseconds}ms",
        )
        tc(
            "filter",
            "add",
            "dev",
            "eth0",
            "parent",
            "1:",
            "protocol",
            "ip",
            "flower",
            "dst_ip",
            str(address),
            "ip_proto",
            "tcp",
            "src_port",
            "26257",
            "tcp_flags",
            "0/2",
            "classid",
            "1:3",
        )
        yield
    finally:
        tc("qdisc", "del", "dev", "eth0", "root", "handle", "1:")
