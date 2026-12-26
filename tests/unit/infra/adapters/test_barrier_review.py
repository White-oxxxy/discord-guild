from dataclasses import replace
from datetime import datetime
from uuid import UUID, uuid4

import pytest

from src.infra.adapters.inbox_outbox.exception.review import (
    InvalidBarrierReviewException,
)
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope
from src.infra.adapters.inbox_outbox.review.authorization import (
    DisabledBarrierReviewAuthorizer,
)
from src.infra.adapters.inbox_outbox.review.types import BarrierReviewReason
from src.infra.adapters.inbox_outbox.review.validator import BarrierReviewValidator
from tests.factories.barrier_review import confirm_review, snapshot_review


async def test_default_authorizer_never_grants_operator_access() -> None:
    authorizer = DisabledBarrierReviewAuthorizer()

    assert await authorizer.authorize(confirm_review(snapshot_review())) is None


def test_only_confirmed_snapshot_and_routed_checkpoint_are_eligible() -> None:
    snapshot = snapshot_review()
    checkpoint = replace(
        snapshot,
        scope=BarrierScope.PARTITION,
        reason=BarrierReviewReason.DUPLICATE_CHECKPOINT,
        stream_position=0,
    )

    BarrierReviewValidator.validate(confirm_review(snapshot))
    BarrierReviewValidator.validate(confirm_review(checkpoint))


@pytest.mark.parametrize(
    "reason",
    [
        reason
        for reason in BarrierReviewReason
        if reason
        not in (
            BarrierReviewReason.LEGACY_SNAPSHOT,
            BarrierReviewReason.DUPLICATE_CHECKPOINT,
        )
    ],
)
def test_incomplete_or_automatic_review_cannot_be_confirmed(
    reason: BarrierReviewReason,
) -> None:
    request = confirm_review(replace(snapshot_review(), reason=reason))

    with pytest.raises(InvalidBarrierReviewException):
        BarrierReviewValidator.validate(request)


def test_request_requires_nonempty_identifiers_for_the_case_and_attempt() -> None:
    request = confirm_review(snapshot_review())
    empty = UUID(int=0)

    with pytest.raises(InvalidBarrierReviewException):
        BarrierReviewValidator.validate(replace(request, case_id=empty))

    with pytest.raises(InvalidBarrierReviewException):
        BarrierReviewValidator.validate(replace(request, request_id=empty))


def test_review_must_bind_the_target_and_independent_source() -> None:
    review = snapshot_review()
    checkpoint = replace(
        review,
        scope=BarrierScope.PARTITION,
        reason=BarrierReviewReason.DUPLICATE_CHECKPOINT,
    )

    for invalid in (
        replace(review, scope=BarrierScope.STREAM),
        replace(review, scope=BarrierScope.PARTITION),
        replace(review, reason=BarrierReviewReason.DUPLICATE_CHECKPOINT),
        replace(review, stream_position=0),
        replace(review, stream_position=True),
        replace(review, stream_position=2**64),
        replace(review, guild_id=None),
        replace(review, guild_id="0"),
        replace(review, quarantine_version=-1),
        replace(review, quarantine_version=True),
        replace(review, processed_at=datetime(2026, 12, 4)),
        replace(review, message_sha256=None),
        replace(review, message_sha256="X" * 64),
        replace(review, evidence_id=UUID(int=0)),
        replace(review, evidence_id=uuid4()),
        replace(review, evidence_fact_id=uuid4()),
        replace(review, command_id=review.original_command_id),
        replace(review, original_event_id=review.event_id),
        replace(review, fact_id=None),
        replace(checkpoint, evidence_id=uuid4()),
        replace(checkpoint, stream_position=-1),
    ):
        with pytest.raises(InvalidBarrierReviewException):
            BarrierReviewValidator.validate(confirm_review(invalid))
