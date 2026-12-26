from dataclasses import dataclass
from typing import override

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
        selector = self.selector

        if (
            not self.split
            or selector.blocked is not None
            or selector.cursor is not None
            or not selector.can_try_first
        ):
            return await super()._search()

        async with self._transaction(direct=True):
            first = await self._inbox.try_first(subscription=self.subscription)

            if first is None:
                return None

            if not isinstance(first, InboxCandidate):
                return await self._process_event(first)

        async with self._transaction():
            return await selector.read(self._reader, first)
