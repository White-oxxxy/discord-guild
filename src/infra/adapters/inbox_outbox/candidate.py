from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.infra.adapters.inbox_outbox.message import InboxSubscription


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InboxCandidate:
    subscription: InboxSubscription
    source_context: str
    aggregate_type: str
    queue_key: str


type CandidatePosition = tuple[datetime, UUID]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InboxCandidateCursor:
    after: CandidatePosition | None
    through: CandidatePosition


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InboxCandidatePage:
    heads: tuple[tuple[CandidatePosition, InboxCandidate], ...]
    through: CandidatePosition | None
