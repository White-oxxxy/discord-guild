import json
import subprocess
from pathlib import Path
from statistics import median
from time import monotonic, sleep

from tests.fixtures.node_memory import container_group, node_pids, process_group
from tests.fixtures.sql_cluster import SqlCluster, _compose


def select_probe(
    cluster: SqlCluster,
    directory: Path,
    mode: str,
    *,
    interval: int | None = None,
    check_timeout: int | None = None,
    shutdown: bool = True,
) -> None:
    config = Path("docker_compose/haproxy/haproxy.cfg").read_text()
    start = config.index("    option tcp-check")
    end = config.index("    default-server", start)
    if mode == "builtin":
        config = (
            config[:start] + "    option pgsql-check user guild_probe\n" + config[end:]
        )
    elif mode == "tcp":
        config = config[: config.index("    tcp-check send-binary")] + config[end:]
    else:
        assert mode == "combined"

    if interval is not None:
        assert mode == "combined" and interval in (1, 2, 3, 5)
        baseline = "default-server check inter 1s fall 2 rise 2"
        assert config.count(baseline) == 1
        config = config.replace(
            baseline,
            f"default-server check inter {interval}s fastinter 1s downinter 1s fall 2 rise 2",
        )
        mode = f"{mode}-{interval}s"

    if check_timeout is not None:
        assert mode == "combined" and check_timeout in (1, 2)
        assert config.count("timeout check 2s") == 1
        config = config.replace("timeout check 2s", f"timeout check {check_timeout}s")
        mode = f"{mode}-timeout-{check_timeout}s"

    if not shutdown:
        directive = " on-marked-down shutdown-sessions"
        assert config.count(directive) == 1
        config = config.replace(directive, "")
        mode = f"{mode}-keep"

    target = directory / f"{mode}.cfg"
    target.write_text(config)
    override = directory / f"{mode}.yaml"
    mount = f"{target}:/usr/local/etc/haproxy/haproxy.cfg:ro"
    override.write_text(json.dumps({"services": {"haproxy": {"volumes": [mount]}}}))
    _compose(
        cluster.project,
        "-f",
        str(override),
        "up",
        "-d",
        "--no-deps",
        "--force-recreate",
        "--wait",
        "--wait-timeout",
        "35",
        "haproxy",
        port=cluster.port,
    )


def _cpu(group: Path) -> int:
    for line in (group / "cpu.stat").read_text().splitlines():
        if line.startswith("usage_usec "):
            return int(line.split()[1])
    raise AssertionError(group)


def _connections(cluster: SqlCluster) -> int:
    total = 0
    for node in range(1, 4):
        report = _compose(
            cluster.project,
            "exec",
            "-T",
            "haproxy",
            "wget",
            "-qO-",
            "-T",
            "3",
            f"http://crdb-{node}:8080/_status/vars",
        )
        values = [
            float(line.split()[1])
            for line in report.splitlines()
            if line.split("{")[0].split(" ")[0] == "sql_new_conns"
        ]
        assert values, [
            line[:120] for line in report.splitlines() if "new_conns" in line
        ][:4]
        total += int(sum(values))
    return total


def measure_probe(cluster: SqlCluster, mode: str) -> None:
    root = Path("/sys/fs/cgroup")
    servers = [
        process_group(pid, Path("/proc"), root)
        for pid in node_pids(cluster.project).values()
    ]
    pid = subprocess.check_output(
        [
            "docker",
            "inspect",
            "--format",
            "{{.State.Pid}}",
            f"{cluster.project}-haproxy-1",
        ],
        text=True,
        timeout=5,
    ).strip()
    proxy = container_group(Path("/proc") / pid, root)
    groups = [*servers, proxy]

    sleep(5)
    count = _connections(cluster)
    cpu = [_cpu(group) for group in groups]
    samples = []
    start = monotonic()
    for tick in range(120):
        sleep(max(0, start + tick * 0.25 - monotonic()))
        samples.append(
            [int((group / "memory.current").read_text()) for group in groups]
        )
    sleep(max(0, start + 30 - monotonic()))
    elapsed = monotonic() - start
    usage = [
        (_cpu(group) - value) / 1e4 / elapsed
        for group, value in zip(groups, cpu, strict=True)
    ]
    connections = _connections(cluster) - count
    print(
        f"phase=sql_cost probe={mode} seconds={elapsed:.2f} connections={connections} "
        f"proxy_cpu_pct={usage[-1]:.3f} nodes_cpu_pct={sum(usage[:-1]):.3f} "
        f"proxy_mib={median(row[-1] for row in samples) / 2**20:.2f} "
        f"nodes_mib={median(sum(row[:-1]) for row in samples) / 2**20:.2f}",
        flush=True,
    )
