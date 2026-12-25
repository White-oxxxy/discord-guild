from dataclasses import dataclass, replace
from enum import StrEnum
from typing import Self, override

from dishka import AsyncContainer
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from src.infra.adapters.inbox_outbox.adapters.candidate_reader import (
    SQLAlchemyInboxCandidateReader,
)
from src.infra.adapters.inbox_outbox.candidate import InboxCandidate, InboxCandidatePage
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.db.factory import CockroachSessionFactory
from src.infra.db.session import ReadSession
from src.infra.db.settings import CockroachSettings
from tests.factories.retry_diagnostics import page_path


class PageMode(StrEnum):
    SHARED = "shared"
    SERIALIZABLE = "serializable"
    COMMITTED = "committed"


async def page_sessions(
    scope: AsyncContainer, mode: PageMode
) -> async_sessionmaker[ReadSession] | None:
    if mode is PageMode.SHARED:
        return None

    isolation = "SERIALIZABLE" if mode is PageMode.SERIALIZABLE else "READ COMMITTED"
    settings = await scope.get(CockroachSettings)
    factory = CockroachSessionFactory(
        _settings=replace(settings, read_isolation_level=isolation)
    )
    return factory.create_read_sessionmaker(await scope.get(AsyncEngine))


@dataclass(
    kw_only=True,
)
class PageProcessor(InboxProcessor):
    sessions: async_sessionmaker[ReadSession] | None

    @classmethod
    def from_processor(
        cls, base: InboxProcessor, sessions: async_sessionmaker[ReadSession] | None
    ) -> Self:
        return cls(
            _inbox=base._inbox,
            _transactional_manager=base._transactional_manager,
            _reader=base._reader,
            _handle=base._handle,
            _retry=base._retry,
            selector=base.selector,
            subscription=base.subscription,
            sessions=sessions,
        )

    @override
    async def _search(self) -> InboxCandidatePage | MessageStatus | None:
        selector = self.selector
        direct = (
            selector.blocked is None
            and selector.cursor is None
            and selector.can_try_first
        )
        token = page_path.set("after_first" if direct else "page_only")

        try:
            if self.sessions is None:
                return await super()._search()

            blocked = selector.blocked
            if direct:
                async with self._transaction(direct=True):
                    first = await self._inbox.try_first(subscription=self.subscription)

                    if first is None:
                        return None

                    if not isinstance(first, InboxCandidate):
                        return await self._process_event(first)

                    blocked = first

            self._inbox.reset_selection()
            try:
                async with self.sessions.begin() as session:
                    page = await selector.read(
                        SQLAlchemyInboxCandidateReader(session), blocked
                    )
            except BaseException:
                selector.reset()
                raise

            selector.blocked = None
            return page
        finally:
            page_path.reset(token)
