from dataclasses import dataclass
from typing import override

from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.candidates.models import (
    InboxCandidate,
    InboxCandidatePage,
)
from src.infra.adapters.inbox_outbox.exception.inbox import InboxClaimTimeoutException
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

        if direct and self.split:
            first = await self._try_first()

            if not isinstance(first, InboxCandidate):
                return first

            blocked = first

        self._inbox.reset_selection()

        try:
            async with self._transactional_manager.transaction():
                if direct and not self.split:
                    first = await self._inbox.try_first(subscription=self.subscription)

                    if first is None:
                        return None

                    if not isinstance(first, InboxCandidate):
                        return await self._process_event(first)

                    blocked = first

                page = await selector.read(reader, blocked)

        except InboxClaimTimeoutException:
            raise

        except BaseException as error:
            self._transaction_failed(error)
            raise

        selector.blocked = None

        return page
