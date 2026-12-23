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
