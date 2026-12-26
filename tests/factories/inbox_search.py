from dataclasses import dataclass
from typing import override

from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.candidates.models import (
    InboxCandidate,
    InboxCandidatePage,
)
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor


@dataclass(
    kw_only=True,
)
class SplitSearchProcessor(InboxProcessor):
    split: bool = True

    @override
    async def _search(self) -> InboxCandidatePage | MessageStatus | None:
        assert isinstance(self._inbox, SQLAlchemyInboxAdapter)
        reader = self._inbox._reader
        selector = self.selector
        blocked = selector.blocked
        direct = blocked is None and selector.cursor is None and selector.can_try_first

        async with self._transaction(direct=direct):
            if direct:
                first = await self._inbox.try_first(subscription=self.subscription)

                if first is None:
                    return None

                if not isinstance(first, InboxCandidate):
                    return await self._process_event(first)

                blocked = first

            if not (direct and self.split):
                page = await selector.read(reader, blocked)
                selector.blocked = None
                return page

        async with self._transaction():
            return await selector.read(reader, blocked)
