from pathlib import Path
from time import monotonic_ns


def _anonymous(process: Path) -> int | None:
    for line in (process / "status").read_text().splitlines():
        if line.startswith("RssAnon:"):
            return int(line.split()[1])

    return None


def sample_healthcheck(pid: int, group: Path, proc: Path) -> dict[str, int | None]:
    members = group / "cgroup.procs"
    before = set(members.read_text().split())
    assert str(pid) in before
    others = before - {str(pid)}
    client = None
    client_kib = None

    if len(others) == 1:
        candidate = next(iter(others))
        process = proc / candidate

        try:
            args = (process / "cmdline").read_bytes().rstrip(b"\0").split(b"\0")
            if args[0].split(b"/")[-1] == b"cockroach" and args[1:] == [
                b"sql",
                b"--insecure",
                b"-e",
                b"SELECT 1",
            ]:
                client = int(candidate)
                client_kib = _anonymous(process)
        except (FileNotFoundError, ProcessLookupError):
            pass

    server_kib = _anonymous(proc / str(pid))
    assert server_kib is not None
    timestamp = monotonic_ns()
    current_kib = int((group / "memory.current").read_text()) // 1024
    after = set(members.read_text().split())

    return {
        "time_ns": timestamp,
        "pid": pid,
        "server_kib": server_kib,
        "current_kib": current_kib,
        "client": client,
        "client_kib": client_kib,
        "stable": int(before == after and (not others or client_kib is not None)),
    }
