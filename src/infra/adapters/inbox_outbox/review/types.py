from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from uuid import UUID

from src.infra.adapters.inbox_outbox.quarantine import BarrierScope


class BarrierReviewReason(StrEnum):
    AUTOMATIC = "automatic"
    NOT_ADMITTED = "not_admitted"
    EXPLICIT_HOLD = "explicit_hold"
    UNKNOWN_POSITION = "unknown_position"
    MISSING_COMMAND = "missing_command"
    INCOMPLETE_COMMAND = "incomplete_command"
    MISSING_RECEIPT = "missing_receipt"
    MISSING_DIGEST = "missing_digest"
    INCOMPLETE_EVIDENCE = "incomplete_evidence"
    POSITION_GAP = "position_gap"
    MISSING_HISTORY = "missing_history"
    CONFLICT = "conflict"
    UNREADABLE = "unreadable"
    LEGACY_SNAPSHOT = "legacy_snapshot"
    DUPLICATE_CHECKPOINT = "duplicate_checkpoint"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class BarrierReview:
    barrier_id: UUID
    quarantine_id: UUID
    quarantine_version: int
    scope: BarrierScope
    event_id: UUID | None
    guild_id: str | None
    stream_position: int | None
    reason: BarrierReviewReason
    command_id: UUID | None = None
    processed_at: datetime | None = None
    evidence_id: UUID | None = None
    evidence_fact_id: UUID | None = None
    original_event_id: UUID | None = None
    original_command_id: UUID | None = None
    fact_id: UUID | None = None
    message_sha256: str | None = field(default=None, repr=False)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ConfirmBarrierReview:
    request_id: UUID
    case_id: UUID
    expected: BarrierReview


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class BarrierReviewGrant:
    operator_id: UUID
    confirmation: ConfirmBarrierReview = field(repr=False)
    valid_from: datetime
    expires_at: datetime


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class BarrierReviewAccess:
    principal_id: UUID
    grant: BarrierReviewGrant = field(repr=False)


class BarrierResolutionOutcome(StrEnum):
    RELEASED = "released"
    ALREADY_RELEASED = "already_released"
