from dataclasses import (
    dataclass,
    field,
)
from datetime import (
    UTC,
    datetime,
)
from enum import StrEnum
from uuid import UUID

from src.domain.uuid7 import uuid7_native


class InboxSubscription(StrEnum):
    COMMAND = "command"
    PROJECTION = "projection"
    EVIDENCE = "evidence"


class InboxScanOutcome(StrEnum):
    CLAIM_TIMEOUT = "claim_timeout"
    BUDGET_EXHAUSTED = "budget_exhausted"


class DeferralOutcome(StrEnum):
    SAVED = "saved"
    SKIPPED = "skipped"
    STALE = "stale"


class MessageStatus(StrEnum):
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    PUBLISHED = "PUBLISHED"
    PROCESSED = "PROCESSED"
    FAILED = "FAILED"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class OutboxMessage:
    id: UUID = field(default_factory=uuid7_native)
    event_id: UUID
    event_type: str
    event_version: int = 1
    aggregate_id: str
    aggregate_type: str
    aggregate_version: int | None = None
    payload: dict[str, object]
    source_context: str
    status: MessageStatus = field(default=MessageStatus.PENDING)
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    published_at: datetime | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InboxMessage:
    id: UUID = field(default_factory=uuid7_native)
    subscription: InboxSubscription
    event_id: UUID
    event_type: str
    event_version: int = 1
    aggregate_id: str
    aggregate_type: str
    aggregate_version: int | None = None
    payload: dict[str, object]
    source_context: str
    status: MessageStatus = field(default=MessageStatus.PENDING)
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    processed_at: datetime | None = None
