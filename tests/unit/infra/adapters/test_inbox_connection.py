import asyncio
from dataclasses import replace
from unittest.mock import Mock

import pytest
from asyncpg import Connection, UndefinedObjectError
from sqlalchemy.engine import AdaptedConnection

from src.infra.adapters.inbox_outbox.connection import InboxConnectionInitializer
from src.infra.db.availability import DatabaseFailure, DatabaseFailureClassifier
from src.infra.db.exception import DatabaseConnectionTimeoutException
from tests.ioc.database import inbox_settings


async def test_prepare_status_on_new_connection() -> None:
    settings = replace(inbox_settings(), connection_setup_timeout_seconds=3)
    initializer = InboxConnectionInitializer(_settings=settings)
    dbapi = Mock(spec=AdaptedConnection)
    connection = Mock(spec=Connection)

    initializer.connect(dbapi, object())

    dbapi.run_async.assert_called_once_with(initializer.initialize)
    await initializer.initialize(connection)

    connection.fetchval.assert_awaited_once_with(
        "SELECT $1::inbox_message_status, $2::outbox_message_status",
        "PENDING",
        "PENDING",
        timeout=3,
    )
    connection.terminate.assert_not_called()


async def test_setup_timeout_marks_database_unavailable() -> None:
    initializer = InboxConnectionInitializer(_settings=inbox_settings())
    connection = Mock(spec=Connection)
    timeout = TimeoutError()
    connection.fetchval.side_effect = timeout

    with pytest.raises(DatabaseConnectionTimeoutException) as raised:
        await initializer.initialize(connection)

    connection.terminate.assert_called_once_with()
    assert raised.value.__cause__ is timeout
    assert (
        DatabaseFailureClassifier.classify(raised.value) is DatabaseFailure.UNAVAILABLE
    )
    assert DatabaseFailureClassifier.classify(timeout) is DatabaseFailure.QUERY_TIMEOUT


@pytest.mark.parametrize(
    "error", [asyncio.CancelledError(), UndefinedObjectError(), ConnectionError()]
)
async def test_failed_setup_preserves_error(error: BaseException) -> None:
    initializer = InboxConnectionInitializer(_settings=inbox_settings())
    connection = Mock(spec=Connection)
    connection.fetchval.side_effect = error

    with pytest.raises(type(error)) as raised:
        await initializer.initialize(connection)

    assert raised.value is error
    connection.terminate.assert_called_once_with()
