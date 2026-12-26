import asyncio
import logging
from dataclasses import dataclass
from functools import partial
from typing import NewType

from asyncpg import PostgresError
from sqlalchemy.exc import SQLAlchemyError

from src.application.ports.transactional_manager import TransactionalManager
from src.exception import AppException
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    StaleQuarantineEntryException,
)
from src.infra.adapters.inbox_outbox.ports.quarantine import (
    BarrierPageReader,
    CoverageBarrierRelease,
    Quarantine,
)
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierCandidate,
    BarrierCursor,
    BarrierReleaseOutcome,
    CoverageBarrierCandidate,
    GuildBarrierCandidate,
)
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.availability import DatabaseFailure, DatabaseFailureClassifier

logger = logging.getLogger(__name__)

BarrierSignal = NewType("BarrierSignal", asyncio.Event)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class BarrierReconciler:
    _reader: BarrierPageReader
    _quarantine: Quarantine
    _coverage: CoverageBarrierRelease
    _transactional_manager: TransactionalManager
    _retry: TransactionRetry

    async def process_page(
        self, *, cursor: BarrierCursor | None, size: int, stop: asyncio.Event
    ) -> BarrierCursor | None:
        page = await self._retry.run(
            partial(self._reader.read_page, cursor=cursor, size=size)
        )

        for candidate in page.candidates:
            if stop.is_set():
                break

            await self._reconcile(candidate)

        return page.cursor

    async def _reconcile(self, candidate: BarrierCandidate) -> None:
        context: dict[str, object] = {
            "log_type": LogType.DEV,
            "quarantine_id": candidate.decision.id,
        }

        if isinstance(candidate, GuildBarrierCandidate):
            context["guild_id"] = candidate.guild_id

        try:
            outcome = await self._retry.run(partial(self._release, candidate))

        except StaleQuarantineEntryException:
            logger.debug("Inbox barrier decision changed", extra=context)
            return

        except (AppException, SQLAlchemyError, PostgresError, OSError) as error:
            failure = DatabaseFailureClassifier.classify(error)

            if failure in (DatabaseFailure.UNAVAILABLE, DatabaseFailure.POOL_EXHAUSTED):
                raise

            logger.exception(
                "Inbox barrier release failed",
                exc_info=False,
                extra={
                    **context,
                    "failure": failure.value,
                    "error_type": type(error).__name__,
                },
            )
            return

        if outcome is BarrierReleaseOutcome.RELEASED:
            logger.info("Inbox barrier released", extra=context)

        elif outcome is BarrierReleaseOutcome.UNCONFIRMED:
            logger.warning("Inbox barrier lacks confirmation", extra=context)

    async def _release(self, candidate: BarrierCandidate) -> BarrierReleaseOutcome:
        async with self._transactional_manager.transaction():
            if isinstance(candidate, CoverageBarrierCandidate):
                return await self._coverage.release(candidate)

            return await self._quarantine.release_applied(
                candidate.decision,
                guild_id=candidate.guild_id,
                expected_command_id=candidate.command_id,
            )
