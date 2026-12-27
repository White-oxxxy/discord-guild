import json
import os
import subprocess
from errno import ENOSPC
from pathlib import Path

import pytest


@pytest.mark.skipif(
    not os.getenv("GUILD_INVENTORY_IMAGE"),
    reason="Requires a local Guild image and a bounded Docker tmpfs",
)
def test_disk_full_does_not_replace_the_previous_inventory() -> None:
    root = Path.cwd()
    result = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--pull=never",
            "--network=none",
            "--read-only",
            "--memory=256m",
            "--pids-limit=64",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--tmpfs",
            "/scratch:rw,noexec,nosuid,nodev,size=128k,uid=10001,gid=10001,mode=0700",
            "--tmpfs",
            "/output:rw,noexec,nosuid,nodev,size=128k,uid=10001,gid=10001,mode=0700",
            "--mount",
            f"type=bind,src={root}/src,dst=/app/src,readonly",
            "--mount",
            f"type=bind,src={root}/tests,dst=/app/tests,readonly",
            "--entrypoint",
            "python",
            os.environ["GUILD_INVENTORY_IMAGE"],
            "-B",
            "-m",
            "tests.factories.inventory_limits.disk",
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert result.returncode == 0, result.stderr
    assert [json.loads(row) for row in result.stdout.splitlines()] == [
        {"available": 0, "errno": ENOSPC},
        {"available": 4096, "errno": ENOSPC},
        {"available": 8192, "errno": ENOSPC},
        {"available": 12288, "errno": ENOSPC},
        {"stdout_available": 0, "exit_code": 1},
    ]
