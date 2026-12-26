import asyncio
from contextlib import nullcontext
from dataclasses import dataclass, field

from src.infra.adapters.inbox_outbox.candidates.buffer import InboxCandidateBuffer
from src.infra.adapters.inbox_outbox.candidates.models import (
    CandidatePosition,
    InboxCandidate,
    InboxCandidateCursor,
    InboxCandidatePage,
)
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InvalidInboxCandidateBatchException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxCandidateReader
from src.infra.adapters.metrics.inbox import InboxMetrics


@dataclass(
    slots=True,
    kw_only=True,
)
class InboxCandidateSelector:
    buffer: InboxCandidateBuffer
    subscription: InboxSubscription
    gate: asyncio.Lock = field(default_factory=asyncio.Lock, init=False)
    cursor: InboxCandidateCursor | None = field(default=None, init=False)
    blocked: InboxCandidate | None = field(default=None, init=False)
    processed: int = field(default=0, init=False)

    @property
    def metrics(self) -> InboxMetrics | None:
        return self.buffer.metrics

    @property
    def max_batches(self) -> int:
        return self.buffer.settings.max_candidate_batches

    def reset(self) -> None:
        self.buffer.clear()
        self.blocked = None
        self.cursor = None
        self.processed = 0

    async def read(
        self, reader: InboxCandidateReader, blocked: InboxCandidate | None
    ) -> InboxCandidatePage:
        timer = (
            self.metrics.searches.time() if self.metrics is not None else nullcontext()
        )

        with timer:
            return await reader.read_page(
                subscription=self.subscription,
                blocked=blocked,
                cursor=self.cursor,
                size=self.buffer.settings.candidate_batch_size,
            )

    def load(self, page: InboxCandidatePage) -> None:
        if any(key.subscription != self.subscription for _, key in page.heads):
            raise InvalidInboxCandidateBatchException()

        self.buffer.load(page)
        self.processed = 0
        after = self.cursor.after if self.cursor else None
        self.cursor = (
            InboxCandidateCursor(after=after, through=page.through)
            if page.through is not None
            else None
        )

    def first(self) -> tuple[CandidatePosition, InboxCandidate] | None:
        return self.buffer.first()

    @property
    def can_try_first(self) -> bool:
        return self.processed < self.buffer.settings.max_consecutive_claims

    def finish(self, position: CandidatePosition, *, processed: bool) -> None:
        cursor = self.cursor

        if cursor is not None and (cursor.after is None or position > cursor.after):
            self.cursor = (
                InboxCandidateCursor(after=position, through=cursor.through)
                if position < cursor.through
                else None
            )

        size = len(self.buffer)

        if not size:
            self.processed = 0
            return

        if not processed:
            self.buffer.discard()

            if size == 1:
                self.processed = 0

            return

        self.processed += 1
        settings = self.buffer.settings
        budget = (
            settings.max_consecutive_claims
            if size == 1
            else size * settings.max_candidate_rounds
        )

        if self.processed >= budget:
            self.buffer.clear()
            self.processed = 0
        else:
            self.buffer.rotate()
