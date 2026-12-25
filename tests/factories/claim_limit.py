import asyncio
from dataclasses import dataclass, replace
from enum import StrEnum
from typing import override

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from src.infra.adapters.inbox_outbox.candidate import InboxCandidate
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from tests.factories.barrier_inbox import CandidateKeyInboxAdapter
from tests.factories.page_isolation import PageProcessor


class ClaimLimit(StrEnum):
    DEFAULT = "default"
    LOCK = "lock"
    STATEMENT = "statement"
    CLIENT = "client"


class ClaimWaitExpired(TimeoutError):
    pass


@dataclass(
    slots=True,
    kw_only=True,
)
class ClaimWait:
    mode: ClaimLimit = ClaimLimit.DEFAULT
    limit_ms: int = 150
    skips: int = 0


@dataclass(
    kw_only=True,
)
class LimitedInboxAdapter(CandidateKeyInboxAdapter):
    wait: ClaimWait

    @override
    async def claim(self, candidate: InboxCandidate) -> BaseIntegrationEvent | None:
        if self.wait.mode is ClaimLimit.CLIENT:
            timer = asyncio.timeout(self.wait.limit_ms / 1000)
            try:
                async with timer:
                    return await super().claim(candidate)
            except TimeoutError as error:
                if not timer.expired():
                    raise
                raise ClaimWaitExpired from error

        if self.wait.mode is ClaimLimit.DEFAULT:
            return await super().claim(candidate)

        lock = self.wait.mode is ClaimLimit.LOCK
        setting = "lock_timeout" if lock else "statement_timeout"

        await self._session.execute(
            text(f"SET LOCAL {setting} = '{self.wait.limit_ms}ms'")
        )
        try:
            result = await super().claim(candidate)
        except DBAPIError as error:
            code = getattr(error.orig, "sqlstate", None)
            if error.connection_invalidated:
                raise

            if lock and code != "55P03":
                raise
            if not lock and (
                code != "57014" or "statement timeout" not in str(error.orig)
            ):
                raise

            raise ClaimWaitExpired from error

        await self._session.execute(text(f"SET LOCAL {setting} = DEFAULT"))
        return result


@dataclass(
    kw_only=True,
)
class LimitedPageProcessor(PageProcessor):
    @override
    async def _process_next(self) -> MessageStatus | None:
        inbox = self._inbox
        assert isinstance(inbox, LimitedInboxAdapter)

        for _ in range(self.selector.buffer.settings.candidate_batch_size):
            try:
                return await super()._process_next()
            except ClaimWaitExpired:
                inbox.reset_selection()
                inbox.wait.skips += 1
                if self.selector.first() is None and self.selector.cursor is None:
                    return None

        return None


def limited_processor(base: PageProcessor, wait: ClaimWait) -> PageProcessor:
    if wait.mode is ClaimLimit.DEFAULT:
        return base

    inbox = base._inbox
    assert isinstance(inbox, CandidateKeyInboxAdapter)
    adapter = LimitedInboxAdapter(
        inbox._session,
        inbox._model_message_convertor,
        inbox._events,
        inbox._reader,
        wait=wait,
    )
    return LimitedPageProcessor.from_processor(
        replace(base, _inbox=adapter), base.sessions
    )
