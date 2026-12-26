from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from time import monotonic

from src.infra.adapters.inbox_outbox.candidates.models import (
    CandidatePosition,
    InboxCandidate,
    InboxCandidatePage,
)
from src.infra.adapters.inbox_outbox.config.settings import InboxSettings
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InvalidInboxCandidateBatchException,
)
from src.infra.adapters.metrics.inbox import InboxMetrics


@dataclass(
    slots=True,
    kw_only=True,
)
class InboxCandidateBuffer:
    settings: InboxSettings
    metrics: InboxMetrics | None = None
    clock: Callable[[], float] = monotonic
    _heads: deque[tuple[CandidatePosition, InboxCandidate]] = field(
        default_factory=deque, init=False
    )
    _deadline: float = field(default=0, init=False)

    def clear(self) -> None:
        self._heads.clear()
        self._deadline = 0

        if self.metrics is not None:
            self.metrics.depth.set(0)

    def load(self, page: InboxCandidatePage) -> None:
        if self or len(page.heads) > self.settings.candidate_batch_size:
            raise InvalidInboxCandidateBatchException()

        self._deadline = self.clock() + self.settings.candidate_ttl_ms / 1000
        self._heads.extend(page.heads)

        if self.metrics is not None:
            self.metrics.depth.set(len(page.heads))

    def __len__(self) -> int:
        if self._heads and self.clock() >= self._deadline:
            if self.metrics is not None:
                self.metrics.expired.inc()

            self.clear()

        return len(self._heads)

    def first(self) -> tuple[CandidatePosition, InboxCandidate] | None:
        return self._heads[0] if self else None

    def discard(self) -> None:
        self._heads.popleft()

        if self.metrics is not None:
            self.metrics.depth.dec()

    def rotate(self) -> None:
        self._heads.rotate(-1)
