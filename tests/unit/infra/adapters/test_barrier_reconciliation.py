import asyncio
from contextlib import nullcontext
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from src.application.ports.transactional_manager import TransactionalManager
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    StaleQuarantineEntryException,
)
from src.infra.adapters.inbox_outbox.ports.quarantine import (
    BarrierPageReader,
    CoverageBarrierRelease,
    Quarantine,
)
from src.infra.adapters.inbox_outbox.processors.barriers import BarrierReconciler
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierCursor,
    BarrierPage,
    BarrierReleaseOutcome,
    CoverageBarrierCandidate,
    GuildBarrierCandidate,
    QuarantineDecision,
    QuarantineStatus,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry


def _decision() -> QuarantineDecision:
    return QuarantineDecision(
        id=uuid4(),
        version=1,
        status=QuarantineStatus.ADMITTED,
        admitted_event_id=uuid4(),
    )


def _reconciler(
    page: BarrierPage,
    quarantine: Quarantine,
    coverage: CoverageBarrierRelease,
) -> BarrierReconciler:
    reader = AsyncMock(spec=BarrierPageReader)
    reader.read_page.return_value = page
    manager = Mock(spec=TransactionalManager)
    manager.transaction.return_value = nullcontext()

    return BarrierReconciler(
        _reader=reader,
        _quarantine=quarantine,
        _coverage=coverage,
        _transactional_manager=manager,
        _retry=TransactionRetry(),
    )


@pytest.mark.parametrize("stopping", [False, True])
async def test_mixed_page_respects_stop_between_independent_barriers(
    stopping: bool,
) -> None:
    stop = asyncio.Event()
    quarantine = AsyncMock(spec=Quarantine)
    coverage = AsyncMock(spec=CoverageBarrierRelease)
    first = CoverageBarrierCandidate(
        barrier_id=uuid4(), command_id=uuid4(), decision=_decision()
    )
    second = GuildBarrierCandidate(
        guild_id="11", command_id=uuid4(), decision=_decision()
    )
    cursor = BarrierCursor(after=uuid4(), through=uuid4())
    page = BarrierPage(candidates=(first, second), cursor=cursor)
    reconciler = _reconciler(page, quarantine, coverage)

    async def stale(candidate: CoverageBarrierCandidate) -> None:
        if stopping:
            stop.set()

        raise StaleQuarantineEntryException()

    coverage.release.side_effect = stale
    quarantine.release_applied.return_value = BarrierReleaseOutcome.RELEASED

    assert await reconciler.process_page(cursor=None, size=2, stop=stop) == cursor
    coverage.release.assert_awaited_once_with(first)

    if stopping:
        quarantine.release_applied.assert_not_awaited()
    else:
        quarantine.release_applied.assert_awaited_once_with(
            second.decision, guild_id="11", expected_command_id=second.command_id
        )


@pytest.mark.parametrize(
    "failure", [ConnectionRefusedError, TypeError, asyncio.CancelledError]
)
async def test_reconciliation_propagates_database_outage_programming_error_or_cancellation(
    failure: type[BaseException],
) -> None:
    quarantine = AsyncMock(spec=Quarantine)
    coverage = AsyncMock(spec=CoverageBarrierRelease)
    coverage.release.side_effect = failure
    candidate = CoverageBarrierCandidate(
        barrier_id=uuid4(), command_id=uuid4(), decision=_decision()
    )
    page = BarrierPage(candidates=(candidate,), cursor=None)
    reconciler = _reconciler(page, quarantine, coverage)

    with pytest.raises(failure):
        await reconciler.process_page(cursor=None, size=1, stop=asyncio.Event())

    coverage.release.assert_awaited_once_with(candidate)
    quarantine.release_applied.assert_not_awaited()
