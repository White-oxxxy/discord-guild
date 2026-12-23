from pathlib import Path

import pytest

from tests.fixtures import node_memory


def test_node_memory(tmp_path: Path) -> None:
    process = tmp_path / "42"
    process.mkdir()
    (process / "comm").write_text("cockroach\n")
    (process / "cgroup").write_text("0::/docker/test\n")
    (process / "status").write_text(
        "Name: cockroach\nVmRSS: 3072 kB\nRssAnon: 2048 kB\n"
        "RssFile: 1024 kB\nRssShmem: 0 kB\nVmSwap: 0 kB\n"
    )
    (process / "smaps_rollup").write_text(
        "0000-ffff ---p [rollup]\nRss: 3072 kB\nPss: 2560 kB\n"
        "Anonymous: 2048 kB\nPrivate_Dirty: 2048 kB\nShared_Clean: 1024 kB\nSwap: 0 kB\n"
    )
    group = tmp_path / "docker/test"
    group.mkdir(parents=True)
    (group / "memory.current").write_text("4194304\n")
    (group / "memory.stat").write_text(
        "anon 2097152\nfile 1048576\nkernel 1048576\n"
        "inactive_file 0\nactive_file 1048576\nshmem 0\n"
    )

    sample = node_memory.sample_process(42, tmp_path, tmp_path)

    assert sample["status"] == dict(VmRSS=3, RssAnon=2, RssFile=1, RssShmem=0, VmSwap=0)
    assert sample["smaps_rollup"] == dict(
        Rss=3, Pss=2.5, Anonymous=2, Private_Dirty=2, Shared_Clean=1, Swap=0
    )
    assert sample["cgroup"] == dict(
        current=4, anon=2, file=1, kernel=1, inactive_file=0, active_file=1, shmem=0
    )

    (group / "memory.stat").write_text("anon 2097152\n")

    with pytest.raises(AssertionError, match="file"):
        node_memory.sample_process(42, tmp_path, tmp_path)


def test_reject_host_cgroup(tmp_path: Path) -> None:
    process = tmp_path / "42"
    process.mkdir()
    (process / "comm").write_text("cockroach\n")
    (process / "cgroup").write_text("0::/\n")

    with pytest.raises(AssertionError):
        node_memory.sample_process(42, tmp_path, tmp_path)


def test_samples_follow_container_hostname(monkeypatch: pytest.MonkeyPatch) -> None:
    def inspect(*args: object, **kwargs: object) -> str:
        return "crdb-2 42\ncrdb-3 15\ncrdb-1 67\n"

    def sample(pid: int, proc: Path, cgroups: Path) -> dict[str, object]:
        return {"pid": pid}

    monkeypatch.setattr(node_memory.subprocess, "check_output", inspect)
    monkeypatch.setattr(node_memory, "sample_process", sample)

    assert node_memory.sample_nodes("guild-test") == {
        "crdb-1": {"pid": 67},
        "crdb-2": {"pid": 42},
        "crdb-3": {"pid": 15},
    }
