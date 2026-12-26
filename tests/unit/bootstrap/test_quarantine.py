import asyncio
from unittest.mock import AsyncMock, Mock

import pytest
from asyncpg import PostgresError
from dishka import AsyncContainer
from sqlalchemy.exc import SQLAlchemyError

from src.bootstrap.quarantine import run_quarantine
from src.infra.adapters.inbox_outbox.ports.quarantine import QuarantineReader
from src.infra.adapters.message_broker.settings import KafkaSettings
from src.infra.adapters.message_broker.topology import KafkaMetadataAdapter, KafkaRoutes
from src.infra.adapters.transactional_manager.retry import TransactionRetry


def _app(reader: QuarantineReader) -> AsyncContainer:
    components = {
        KafkaSettings: KafkaSettings(
            security_protocol="PLAINTEXT",
            bootstrap_servers=("localhost:9092",),
            error_interval_ms=1,
        ),
        KafkaRoutes: Mock(spec=KafkaRoutes),
        KafkaMetadataAdapter: Mock(spec=KafkaMetadataAdapter),
        QuarantineReader: reader,
        TransactionRetry: TransactionRetry(),
    }
    app = Mock(spec=AsyncContainer)
    app.get.side_effect = components.__getitem__

    return app


@pytest.mark.parametrize(
    "failure",
    [
        SQLAlchemyError("private query"),
        PostgresError("private data"),
        ConnectionError("private address"),
    ],
)
async def test_quarantine_recovers_from_database_failure_without_logging_details(
    failure: Exception, caplog: pytest.LogCaptureFixture
) -> None:
    stop = asyncio.Event()
    reader = AsyncMock(spec=QuarantineReader)

    async def read(*, cursor: object) -> None:
        assert cursor is None
        if reader.read_next.await_count == 1:
            raise failure

        stop.set()

    reader.read_next.side_effect = read

    async with asyncio.timeout(1):
        await run_quarantine(_app(reader), stop)

    assert reader.read_next.await_count == 2
    assert "private" not in caplog.text
    assert [
        getattr(item, "error_type", None)
        for item in caplog.records
        if item.getMessage() == "Quarantine retry interrupted"
    ] == [type(failure).__name__]


@pytest.mark.parametrize("failure", [TypeError, asyncio.CancelledError])
async def test_quarantine_does_not_retry_programming_errors_or_cancellation(
    failure: type[BaseException],
) -> None:
    reader = AsyncMock(spec=QuarantineReader)
    reader.read_next.side_effect = failure

    with pytest.raises(failure):
        async with asyncio.timeout(1):
            await run_quarantine(_app(reader), asyncio.Event())

    reader.read_next.assert_awaited_once()
