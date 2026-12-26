from dataclasses import replace
from datetime import timedelta
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest

from src.infra.adapters.inbox_outbox.exception.review import (
    BarrierReviewDeniedException,
)
from src.infra.adapters.inbox_outbox.review.authorization import (
    BarrierReviewAccessPolicy,
)
from tests.factories.barrier_review import (
    confirm_review,
    review_access,
    snapshot_review,
)


def test_grant_requires_the_authenticated_operator() -> None:
    request = confirm_review(snapshot_review())
    approved = review_access(request)

    assert BarrierReviewAccessPolicy.require_grant(approved, request) is approved.grant

    for access in (
        None,
        review_access(request, operator_id=UUID(int=0)),
        replace(approved, principal_id=uuid4()),
        replace(approved, grant=replace(approved.grant, operator_id=uuid4())),
    ):
        with pytest.raises(BarrierReviewDeniedException):
            BarrierReviewAccessPolicy.require_grant(access, request)


def test_grant_is_bound_to_the_exact_case_request_and_review() -> None:
    review = snapshot_review()
    request = confirm_review(review)
    access = review_access(request)

    for changed in (
        replace(request, case_id=uuid4()),
        replace(request, request_id=uuid4()),
        replace(request, expected=replace(review, barrier_id=uuid4())),
        replace(request, expected=replace(review, quarantine_version=2)),
        replace(request, expected=replace(review, guild_id="12")),
        replace(request, expected=replace(review, message_sha256="cd" * 32)),
        replace(request, expected=replace(review, fact_id=uuid4())),
    ):
        with pytest.raises(BarrierReviewDeniedException):
            BarrierReviewAccessPolicy.require_grant(access, changed)


def test_an_equal_but_untyped_grant_is_denied() -> None:
    review = snapshot_review()
    request = confirm_review(review)
    access = review_access(request)
    malformed = replace(request, expected=replace(review, quarantine_version=True))
    grant = replace(access.grant, confirmation=malformed)

    assert malformed == request

    with pytest.raises(BarrierReviewDeniedException):
        BarrierReviewAccessPolicy.require_grant(replace(access, grant=grant), request)


def test_grant_is_active_from_issue_until_exclusive_expiry() -> None:
    request = confirm_review(snapshot_review())
    access = review_access(request)
    grant = access.grant
    tick = timedelta(microseconds=1)

    with patch("src.infra.adapters.inbox_outbox.review.authorization._now") as now:
        for instant in (grant.valid_from, grant.expires_at - tick):
            now.return_value = instant

            assert BarrierReviewAccessPolicy.require_grant(access, request) is grant

        for instant in (grant.valid_from - tick, grant.expires_at):
            now.return_value = instant

            with pytest.raises(BarrierReviewDeniedException):
                BarrierReviewAccessPolicy.require_grant(access, request)


def test_grant_requires_a_valid_timezone_aware_interval() -> None:
    request = confirm_review(snapshot_review())
    grant = review_access(request).grant

    for invalid in (
        replace(grant, valid_from=grant.valid_from.replace(tzinfo=None)),
        replace(grant, expires_at=grant.expires_at.replace(tzinfo=None)),
        replace(grant, valid_from=grant.expires_at),
        replace(grant, expires_at=grant.valid_from - timedelta(seconds=1)),
    ):
        with pytest.raises(BarrierReviewDeniedException):
            BarrierReviewAccessPolicy.require_active(invalid)
