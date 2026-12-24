from dataclasses import dataclass
from typing import override

from src.infra.adapters.inbox_outbox.candidate import InboxCandidate, InboxCandidatePage
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor


async def combined_search(
    self: InboxProcessor,
) -> InboxCandidatePage | MessageStatus | None:
    selector = self.selector
    direct = (
        selector.blocked is None and selector.cursor is None and selector.can_try_first
    )
    blocked = selector.blocked

    async with self._transaction(direct=direct):
        if direct:
            first = await self._inbox.try_first(subscription=self.subscription)

            if first is None:
                return None

            if not isinstance(first, InboxCandidate):
                return await self._process_event(first)

            blocked = first

        page = await selector.read(self._reader, blocked)

    selector.blocked = None

    return page


@dataclass(
    kw_only=True,
)
class SplitSearchProcessor(InboxProcessor):
    split: bool = True

    @override
    async def _search(self) -> InboxCandidatePage | MessageStatus | None:
        if self.split:
            return await super()._search()

        return await combined_search(self)
