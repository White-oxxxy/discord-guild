from datetime import UTC, datetime
from uuid import uuid4

from src.infra.adapters.inbox_outbox.quarantine import BarrierScope
from src.infra.adapters.inbox_outbox.review.types import (
    BarrierReview,
    BarrierReviewReason,
    ConfirmBarrierReview,
)


def confirm_review(expected: BarrierReview) -> ConfirmBarrierReview:
    return ConfirmBarrierReview(request_id=uuid4(), case_id=uuid4(), expected=expected)


def snapshot_review() -> BarrierReview:
    return BarrierReview(
        barrier_id=uuid4(),
        quarantine_id=uuid4(),
        quarantine_version=1,
        scope=BarrierScope.GUILD,
        event_id=uuid4(),
        guild_id="11",
        stream_position=2,
        reason=BarrierReviewReason.LEGACY_SNAPSHOT,
        command_id=uuid4(),
        processed_at=datetime.now(UTC),
        original_event_id=uuid4(),
        original_command_id=uuid4(),
        fact_id=uuid4(),
        message_sha256="ab" * 32,
    )
