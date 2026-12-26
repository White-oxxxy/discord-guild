from enum import StrEnum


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
