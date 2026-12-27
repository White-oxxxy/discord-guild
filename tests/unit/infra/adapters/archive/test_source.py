import re
from builtins import anext
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import pytest
from asyncpg import PostgresError
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker

from src.infra.adapters.archive.inventory.exception import (
    InvalidInventoryCutException,
    InventoryCutExpiredException,
    InventoryLimitExceededException,
    InventoryOriginMismatchException,
    InventorySourceException,
)
from src.infra.adapters.archive.inventory.source import (
    EVENTS,
    STREAMS,
    InventorySourceReader,
)
from src.infra.adapters.archive.settings import InventorySettings
from src.infra.db.session import ReadSession
from tests.factories.inventory_builder import ORIGIN, inventory_snapshot


def inventory_session(sessions: MagicMock) -> AsyncMock:
    session = AsyncMock(spec=ReadSession)
    session.execute.return_value = MagicMock()
    session.execute.return_value.one_or_none.return_value = (
        ORIGIN.cluster_id,
        ORIGIN.database_id,
    )
    sessions.begin.return_value.__aenter__.return_value = session

    return session


def event_page(*rows: tuple[int, str]) -> MagicMock:
    result = MagicMock()
    result.close = AsyncMock()
    result.mappings.return_value.__aiter__.return_value = [
        {"aggregate_id": UUID(int=1), "aggregate_version": version, "payload": payload}
        for version, payload in rows
    ]

    return result


async def test_page_limit_accounts_for_the_first_row_that_did_not_fit() -> None:
    sessions = MagicMock(spec=async_sessionmaker)
    session = inventory_session(sessions)
    large = "x" * 900
    pages = [
        event_page((1, "a")),
        event_page((2, "b"), (3, large)),
        event_page((3, large)),
        event_page((4, "d")),
        event_page((5, "e"), (6, "f"), (7, "g"), (8, "h")),
        event_page(),
    ]
    session.stream.side_effect = pages
    settings = InventorySettings(page_size=5, page_growth_factor=4, max_page_bytes=1024)
    reader = InventorySourceReader(_sessions=sessions, _settings=settings)

    rows = [row.number async for row in reader.rows(EVENTS, inventory_snapshot())]

    assert rows == list(range(1, 9))
    statements = [call.args[0] for call in session.stream.await_args_list]
    queries = [
        str(statement.compile(compile_kwargs={"literal_binds": True}))
        for statement in statements
    ]
    limits = [n for query in queries for n in re.findall(r"LIMIT (\d+)", query)]
    assert limits == ["1", "4", "1", "1", "4", "5"]
    assert all(query.index("LIMIT ") < query.index("WHERE EXISTS") for query in queries)
    assert session.execute.await_count == len(pages) + 1

    for result in pages:
        result.close.assert_awaited_once()


async def test_limit_applies_to_encoded_data_even_for_one_event() -> None:
    sessions = MagicMock(spec=async_sessionmaker)
    session = inventory_session(sessions)
    page = event_page((1, "я" * 200))
    session.stream.return_value = page
    reader = InventorySourceReader(
        _sessions=sessions, _settings=InventorySettings(max_page_bytes=1024)
    )

    with pytest.raises(InventoryLimitExceededException) as failure:
        await anext(reader.rows(EVENTS, inventory_snapshot()))

    assert failure.value.part == "domain_events"
    page.close.assert_awaited_once()
    sessions.begin.return_value.__aexit__.assert_awaited_once()


@pytest.mark.parametrize("wrapped", [False, True])
@pytest.mark.parametrize(
    ("state", "message", "expired"),
    [
        ("XXUUU", "batch timestamp must be after replica GC threshold", True),
        ("XXUUU", "another CockroachDB error", False),
        ("40001", "must be after replica GC threshold", False),
    ],
)
async def test_gc_requires_both_the_sqlstate_and_the_message(
    state: str,
    message: str,
    wrapped: bool,
    expired: bool,
) -> None:
    sessions = MagicMock(spec=async_sessionmaker)
    session = inventory_session(sessions)
    driver = PostgresError.new({"C": state, "M": message})
    error = DBAPIError(None, None, driver) if wrapped else driver
    session.stream.side_effect = error
    source = InventorySourceReader(_sessions=sessions, _settings=InventorySettings())
    cut = Decimal("1798378576798123456.0000000001")
    expected = InventoryCutExpiredException if expired else InventorySourceException

    with pytest.raises(expected) as failure:
        await anext(source.rows(STREAMS, inventory_snapshot(cut)))

    assert failure.value.__cause__ is error
    if isinstance(failure.value, InventoryCutExpiredException):
        assert failure.value.cut == cut

    session.execute.assert_awaited_once()
    assert session.execute.await_args_list[0].args[1] == {"cut": cut}
    session.stream.assert_awaited_once()
    sessions.begin.return_value.__aexit__.assert_awaited_once()


async def test_snapshot_rejects_imprecise_timestamps() -> None:
    sessions = MagicMock(spec=async_sessionmaker)
    session = inventory_session(sessions)
    session.scalar.return_value = 1798378576798123456.0
    source = InventorySourceReader(_sessions=sessions, _settings=InventorySettings())

    with pytest.raises(InvalidInventoryCutException):
        await source.snapshot()


@pytest.mark.parametrize(
    "identity",
    [None, (UUID(int=0), 104), (ORIGIN.cluster_id, 0), (ORIGIN.cluster_id, True)],
)
async def test_snapshot_requires_a_known_source(
    identity: tuple[UUID, int] | None,
) -> None:
    sessions = MagicMock(spec=async_sessionmaker)
    session = inventory_session(sessions)
    session.execute.return_value.one_or_none.return_value = identity
    source = InventorySourceReader(_sessions=sessions, _settings=InventorySettings())

    with pytest.raises(InventorySourceException):
        await source.snapshot(Decimal("10"))

    session.scalar.assert_not_awaited()
    session.stream.assert_not_awaited()


@pytest.mark.parametrize(
    "other",
    [(UUID(int=8), ORIGIN.database_id), (ORIGIN.cluster_id, 105)],
)
async def test_empty_last_page_cannot_hide_a_change_of_origin(
    other: tuple[UUID, int],
) -> None:
    sessions = MagicMock(spec=async_sessionmaker)
    session = inventory_session(sessions)
    session.execute.return_value.one_or_none.return_value = other
    last = event_page()
    session.stream.side_effect = [event_page((1, "a")), last]
    source = InventorySourceReader(_sessions=sessions, _settings=InventorySettings())

    rows = source.rows(EVENTS, inventory_snapshot())
    assert (await anext(rows)).number == 1

    with pytest.raises(InventoryOriginMismatchException):
        await anext(rows)

    assert session.stream.await_count == 2
    last.close.assert_awaited_once()
    assert sessions.begin.return_value.__aexit__.await_count == 2


async def test_confirmation_does_not_choose_another_cut() -> None:
    sessions = MagicMock(spec=async_sessionmaker)
    session = inventory_session(sessions)
    session.scalar.return_value = inventory_snapshot().cut
    source = InventorySourceReader(_sessions=sessions, _settings=InventorySettings())

    snapshot = await source.snapshot()
    assert snapshot == inventory_snapshot()
    session.execute.return_value.one_or_none.return_value = (ORIGIN.cluster_id, 105)

    with pytest.raises(InventoryOriginMismatchException):
        await source.confirm(snapshot)

    session.scalar.assert_awaited_once()


async def test_connection_failure_is_not_an_expired_cut() -> None:
    sessions = MagicMock(spec=async_sessionmaker)
    sessions.begin.return_value.__aenter__.side_effect = ConnectionError("interrupted")
    source = InventorySourceReader(_sessions=sessions, _settings=InventorySettings())

    with pytest.raises(InventorySourceException):
        await source.snapshot()

    with pytest.raises(InventorySourceException):
        await anext(source.rows(STREAMS, inventory_snapshot()))


async def test_invalid_cut_does_not_open_a_session() -> None:
    sessions = MagicMock(spec=async_sessionmaker)
    source = InventorySourceReader(_sessions=sessions, _settings=InventorySettings())

    with pytest.raises(InvalidInventoryCutException):
        await anext(source.rows(STREAMS, inventory_snapshot(Decimal("NaN"))))

    sessions.begin.assert_not_called()
