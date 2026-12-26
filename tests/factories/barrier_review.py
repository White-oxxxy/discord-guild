from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from src.infra.adapters.inbox_outbox.quarantine import BarrierScope
from src.infra.adapters.inbox_outbox.review.types import (
    BarrierReview,
    BarrierReviewAccess,
    BarrierReviewGrant,
    BarrierReviewReason,
    ConfirmBarrierReview,
)


def confirm_review(expected: BarrierReview) -> ConfirmBarrierReview:
    return ConfirmBarrierReview(request_id=uuid4(), case_id=uuid4(), expected=expected)


def review_access(
    request: ConfirmBarrierReview,
    *,
    operator_id: UUID | None = None,
) -> BarrierReviewAccess:
    principal = operator_id if operator_id is not None else uuid4()
    now = datetime.now(UTC)

    return BarrierReviewAccess(
        principal_id=principal,
        grant=BarrierReviewGrant(
            operator_id=principal,
            confirmation=request,
            valid_from=now - timedelta(minutes=1),
            expires_at=now + timedelta(minutes=1),
        ),
    )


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
