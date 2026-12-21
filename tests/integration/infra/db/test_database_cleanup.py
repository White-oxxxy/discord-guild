from unittest.mock import patch
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from tests.database import mark_database, run
from tests.fixtures.db import _temporary_database


async def test_clean_only_confirmed_inactive_database(
    cockroach_url: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("TEST_COCKROACH_URL", cockroach_url)
    active = f"test_queue_{uuid4().hex}"
    abandoned = f"test_{uuid4().hex}"
    admin = create_async_engine(cockroach_url)

    try:
        async with _temporary_database(cockroach_url, active):
            async with admin.begin() as connection:
                await connection.exec_driver_sql(f"CREATE DATABASE {abandoned}")

            try:
                with pytest.raises(SystemExit, match="unmarked"):
                    await run(abandoned)

                async with admin.begin() as connection:
                    await mark_database(connection, abandoned)

                await admin.dispose()
                await run(None)
                output = capsys.readouterr().out
                assert f"{active} active" in output
                assert f"{abandoned} no pytest session visible" in output

                with pytest.raises(SystemExit, match="in use"):
                    await run(active)

                with (
                    patch("builtins.input", return_value=active),
                    pytest.raises(SystemExit, match="Cancelled"),
                ):
                    await run(abandoned)

                with (
                    patch("builtins.input", side_effect=EOFError),
                    pytest.raises(SystemExit, match="Cancelled"),
                ):
                    await run(abandoned)

                with patch("builtins.input", return_value=abandoned):
                    await run(abandoned)

                async with admin.connect() as connection:
                    names = set(
                        (await connection.exec_driver_sql("SHOW DATABASES")).scalars()
                    )
                    assert active in names
                    assert abandoned not in names
            finally:
                async with admin.begin() as connection:
                    await connection.exec_driver_sql(
                        f"DROP DATABASE IF EXISTS {abandoned} CASCADE"
                    )
    finally:
        await admin.dispose()
