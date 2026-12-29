from collections.abc import Iterator
from contextlib import contextmanager
from unittest.mock import patch

import pytest
from asyncpg import Connection, StatementCompletionUnknownError
from sqlalchemy.exc import DBAPIError


@contextmanager
def lost_commit_response(*, committed: bool) -> Iterator[None]:
    execute = Connection.execute
    commits = 0

    async def interrupt(
        connection: Connection, query: str, *args: object, timeout: float | None = None
    ) -> str:
        nonlocal commits

        if query != "COMMIT;":
            return await execute(connection, query, *args, timeout=timeout)

        commits += 1
        await execute(connection, query if committed else "ROLLBACK;", timeout=timeout)
        raise StatementCompletionUnknownError("statement completion unknown")

    with (
        patch.object(Connection, "execute", interrupt),
        pytest.raises(DBAPIError) as error,
    ):
        yield

    assert getattr(error.value.orig, "sqlstate", None) == "40003"
    assert commits == 1
