from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime
from time import monotonic
from typing import override
from uuid import UUID

from src.infra.adapters.inbox_outbox.candidates.buffer import InboxCandidateBuffer
from src.infra.adapters.inbox_outbox.candidates.models import (
    CandidatePosition,
    InboxCandidate,
    InboxCandidatePage,
)
from src.infra.adapters.inbox_outbox.candidates.selector import InboxCandidateSelector
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.candidate_reader import (
    CANDIDATE_BATCH_SIZE,
    InboxCandidateReader,
)
from src.infra.adapters.inbox_outbox.processors.inbox import (
    CandidateScan,
    InboxPollResult,
    InboxProcessor,
)
from tests.ioc.database import inbox_settings

MAX_CANDIDATE_BATCHES = 8


def batch(
    size: int,
    start: int = 0,
    subscription: InboxSubscription = InboxSubscription.COMMAND,
) -> InboxCandidatePage:
    now = datetime.now(UTC)
    heads = tuple(
        (
            (now, UUID(int=i)),
            InboxCandidate(
                subscription=subscription,
                source_context="Collector",
                aggregate_type="DiscordObservation",
                queue_key=str(i),
            ),
        )
        for i in range(start, start + size)
    )

    return InboxCandidatePage(heads=heads, through=heads[-1][0] if heads else None)


class SerialSelector(InboxCandidateSelector):
    @override
    def finish(self, position: CandidatePosition, *, processed: bool) -> None:
        if self.first() is None:
            return

        self.processed += 1

        if (
            not processed
            or self.processed >= self.buffer.settings.max_consecutive_claims
        ):
            self.buffer.discard()
            self.processed = 0

            if not self.buffer:
                self.cursor = None


def make_selector(
    *, rounds: int = 2, limit: int = 8, clock: Callable[[], float] = monotonic
) -> InboxCandidateSelector:
    settings = replace(
        inbox_settings(), max_candidate_rounds=rounds or 1, max_consecutive_claims=limit
    )
    selector_type = InboxCandidateSelector if rounds else SerialSelector

    return selector_type(
        buffer=InboxCandidateBuffer(settings=settings, clock=clock),
        subscription=InboxSubscription.COMMAND,
    )


class BaselineProcessor(InboxProcessor):
    @override
    async def _process_next(self, scan: CandidateScan) -> InboxPollResult:
        assert isinstance(self._reader, InboxCandidateReader)
        async with self._transactional_manager.transaction():
            first = await self._inbox.try_first(subscription=self.subscription)

            if first is None:
                return None

            if not isinstance(first, InboxCandidate):
                return await self._process_event(first)

            excluded = [first]
            batch = await self._reader.find_batch(
                subscription=self.subscription, excluded=excluded
            )

        for page in range(MAX_CANDIDATE_BATCHES):
            for candidate in batch:
                async with self._transactional_manager.transaction():
                    event = await self._inbox.claim(candidate)

                    if event is not None:
                        return await self._process_event(event)

            if len(batch) < CANDIDATE_BATCH_SIZE or page + 1 == MAX_CANDIDATE_BATCHES:
                break

            excluded.extend(batch)

            async with self._transactional_manager.transaction():
                batch = await self._reader.find_batch(
                    subscription=self.subscription, excluded=excluded
                )

        return None
