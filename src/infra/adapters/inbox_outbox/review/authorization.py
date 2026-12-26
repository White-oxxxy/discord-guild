from datetime import UTC, datetime
from typing import override
from uuid import UUID

from src.infra.adapters.inbox_outbox.exception.review import (
    BarrierReviewDeniedException,
    InvalidBarrierReviewException,
)
from src.infra.adapters.inbox_outbox.ports.review import BarrierReviewAuthorizer
from src.infra.adapters.inbox_outbox.review.types import (
    BarrierReviewAccess,
    BarrierReviewGrant,
    ConfirmBarrierReview,
)
from src.infra.adapters.inbox_outbox.review.validator import BarrierReviewValidator


def _now() -> datetime:
    return datetime.now(UTC)


class DisabledBarrierReviewAuthorizer(BarrierReviewAuthorizer):
    @override
    async def authorize(
        self, request: ConfirmBarrierReview
    ) -> BarrierReviewAccess | None:
        return None


class BarrierReviewAccessPolicy:
    @classmethod
    def require_grant(
        cls,
        access: BarrierReviewAccess | None,
        request: ConfirmBarrierReview,
    ) -> BarrierReviewGrant:
        if not isinstance(access, BarrierReviewAccess):
            raise BarrierReviewDeniedException()

        grant = access.grant

        if (
            not isinstance(grant, BarrierReviewGrant)
            or not isinstance(access.principal_id, UUID)
            or not access.principal_id.int
            or not isinstance(grant.operator_id, UUID)
            or access.principal_id != grant.operator_id
        ):
            raise BarrierReviewDeniedException()

        try:
            BarrierReviewValidator.validate(grant.confirmation)
        except InvalidBarrierReviewException:
            raise BarrierReviewDeniedException() from None

        if grant.confirmation != request:
            raise BarrierReviewDeniedException()

        cls.require_active(grant)

        return grant

    @staticmethod
    def require_active(grant: BarrierReviewGrant) -> None:
        if (
            not isinstance(grant.valid_from, datetime)
            or grant.valid_from.utcoffset() is None
            or not isinstance(grant.expires_at, datetime)
            or grant.expires_at.utcoffset() is None
            or not grant.valid_from <= _now() < grant.expires_at
        ):
            raise BarrierReviewDeniedException()
