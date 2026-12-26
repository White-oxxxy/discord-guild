from abc import ABC, abstractmethod
from collections.abc import Sequence

from src.infra.adapters.inbox_outbox.candidates.models import (
    InboxCandidate,
    InboxCandidateCursor,
    InboxCandidatePage,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription

CANDIDATE_BATCH_SIZE = 16


class InboxCandidateReader(ABC):
    @abstractmethod
    async def find_batch(
        self,
        *,
        subscription: InboxSubscription,
        excluded: Sequence[InboxCandidate] = (),
    ) -> tuple[InboxCandidate, ...]: ...

    @abstractmethod
    async def read_page(
        self,
        *,
        subscription: InboxSubscription,
        blocked: InboxCandidate | None,
        cursor: InboxCandidateCursor | None,
        size: int,
    ) -> InboxCandidatePage: ...
