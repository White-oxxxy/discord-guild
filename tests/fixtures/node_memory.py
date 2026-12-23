import os
import subprocess
from datetime import UTC, datetime
from pathlib import Path


def _metrics(data: str, keys: tuple[str, ...], divisor: int) -> dict[str, float]:
    result = {}

    for line in data.splitlines():
        key, *fields = line.split()
        name = key.removesuffix(":")

        if name in keys:
            result[name] = round(int(fields[0]) / divisor, 3)

    assert result.keys() == set(keys), set(keys) - result.keys()
    return result


def _rollup(path: Path) -> str:
    try:
        return path.read_text()
    except PermissionError:
        if os.getenv("GITHUB_ACTIONS") != "true":
            raise

        return subprocess.check_output(
            ["sudo", "-n", "cat", str(path)], text=True, timeout=2
        )


def process_group(pid: int, proc: Path, cgroups: Path) -> Path:
    process = proc / str(pid)
    assert (process / "comm").read_text().strip() == "cockroach"

    return container_group(process, cgroups)


def container_group(process: Path, cgroups: Path) -> Path:
    group = (process / "cgroup").read_text().splitlines()
    relative = next(line[4:] for line in group if line.startswith("0::/"))
    assert relative and ".." not in Path(relative).parts
    return cgroups / relative


def sample_process(pid: int, proc: Path, cgroups: Path) -> dict[str, object]:
    directory = process_group(pid, proc, cgroups)
    process = proc / str(pid)

    return {
        "sampled_at": datetime.now(UTC).isoformat(),
        "pid": pid,
        "status": _metrics(
            (process / "status").read_text(),
            ("VmRSS", "RssAnon", "RssFile", "RssShmem", "VmSwap"),
            1024,
        ),
        "smaps_rollup": _metrics(
            _rollup(process / "smaps_rollup"),
            ("Rss", "Pss", "Anonymous", "Private_Dirty", "Shared_Clean", "Swap"),
            1024,
        ),
        "cgroup": {
            "current": round(
                int((directory / "memory.current").read_text()) / 2**20, 3
            ),
            **_metrics(
                (directory / "memory.stat").read_text(),
                ("anon", "file", "kernel", "inactive_file", "active_file", "shmem"),
                2**20,
            ),
        },
    }


def node_pids(project: str) -> dict[str, int]:
    hosts = ("crdb-1", "crdb-2", "crdb-3")
    output = subprocess.check_output(
        [
            "docker",
            "inspect",
            "--format",
            "{{.Config.Hostname}} {{.State.Pid}}",
            *(f"{project}-{host}-1" for host in hosts),
        ],
        text=True,
        timeout=4,
    )
    processes = dict(line.split() for line in output.splitlines())
    assert processes.keys() == set(hosts)

    return {host: int(pid) for host, pid in processes.items()}


def sample_nodes(project: str) -> dict[str, dict[str, object]]:
    return {
        host: sample_process(pid, Path("/proc"), Path("/sys/fs/cgroup"))
        for host, pid in node_pids(project).items()
    }
