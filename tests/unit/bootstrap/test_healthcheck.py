from pathlib import Path

import pytest

from tests.fixtures.healthcheck import gateway_transitions, sample_healthcheck


@pytest.mark.parametrize(
    ("members", "command", "stable", "client"),
    [
        ("42", None, 1, None),
        ("42 51", b"/cockroach/cockroach\0sql\0--insecure\0-e\0SELECT 1\0", 1, 51),
        ("42 51", b"cockroach\0sql\0--insecure\0-e\0SELECT 2\0", 0, None),
        (
            "42 51",
            b"/usr/bin/curl\0-fsS\0--max-time\x002\0http://127.0.0.1:8080/health?ready=1\0",
            1,
            51,
        ),
        (
            "42 51",
            b"curl\0-fsS\0--max-time\x002\0http://127.0.0.1:8080/health\0",
            0,
            None,
        ),
        ("42 51", None, 0, None),
        ("42 51 52", None, 0, None),
    ],
)
def test_healthcheck_sample(
    tmp_path: Path, members: str, command: bytes | None, stable: int, client: int | None
) -> None:
    (tmp_path / "cgroup.procs").write_text(members)
    (tmp_path / "memory.current").write_text("4194304")
    server = tmp_path / "42"
    server.mkdir()
    (server / "status").write_text("RssAnon: 2048 kB\n")

    if command is not None:
        process = tmp_path / "51"
        process.mkdir()
        (process / "cmdline").write_bytes(command)
        (process / "status").write_text("RssAnon: 1024 kB\n")

    sample = sample_healthcheck(42, tmp_path, tmp_path)

    assert sample["stable"] == stable
    assert sample["client"] == client
    assert sample["client_kib"] == (1024 if client else None)
    assert sample["server_kib"] == 2048
    assert sample["current_kib"] == 4096


def test_changed_processes_excluded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    members = tmp_path / "cgroup.procs"
    members.write_text("42")
    (tmp_path / "memory.current").write_text("4194304")
    server = tmp_path / "42"
    server.mkdir()
    (server / "status").write_text("RssAnon: 2048 kB\n")

    def start_client() -> int:
        members.write_text("42 51")
        return 10

    monkeypatch.setattr("tests.fixtures.healthcheck.monotonic_ns", start_client)

    assert sample_healthcheck(42, tmp_path, tmp_path)["stable"] == 0


def test_repeated_gateway_messages() -> None:
    down = "Server cockroach/crdb-3 is DOWN, reason: timeout"
    logs = "\n".join(
        [
            down,
            f"[WARNING] {down}",
            "Server cockroach/crdb-2 is DOWN",
            "Server cockroach/crdb-3 is UP",
            down,
        ]
    )
    assert gateway_transitions(logs) == [
        ("crdb-3", "DOWN"),
        ("crdb-2", "DOWN"),
        ("crdb-3", "UP"),
        ("crdb-3", "DOWN"),
    ]
