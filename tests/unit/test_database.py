from uuid import uuid4

import pytest

from tests.database import run


async def test_database_commands_require_external_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("TEST_COCKROACH_URL", raising=False)

    with pytest.raises(SystemExit, match="TEST_COCKROACH_URL"):
        await run(None)


@pytest.mark.parametrize(
    "name",
    [
        "",
        "*",
        "defaultdb",
        "test_queue_*",
        "test_123",
        pytest.param(f"test_{uuid4().hex};", id="trailing-semicolon"),
    ],
)
async def test_clean_requires_exact_name(
    monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    monkeypatch.setenv(
        "TEST_COCKROACH_URL", "cockroachdb+asyncpg://localhost/defaultdb"
    )

    with pytest.raises(SystemExit, match="exact"):
        await run(name)
