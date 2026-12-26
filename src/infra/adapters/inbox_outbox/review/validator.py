import re
from datetime import datetime
from uuid import UUID

from src.domain.validators.discord_id import is_snowflake
from src.infra.adapters.inbox_outbox.exception.review import (
    InvalidBarrierReviewException,
)
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope
from src.infra.adapters.inbox_outbox.review.types import (
    BarrierReview,
    BarrierReviewReason,
    ConfirmBarrierReview,
)


class BarrierReviewValidator:
    @classmethod
    def validate(cls, request: ConfirmBarrierReview) -> None:
        if not isinstance(request, ConfirmBarrierReview) or not isinstance(
            request.expected, BarrierReview
        ):
            raise InvalidBarrierReviewException()

        review = request.expected
        identities = (
            request.request_id,
            request.case_id,
            review.barrier_id,
            review.quarantine_id,
            review.command_id,
            review.event_id,
            review.original_event_id,
            review.original_command_id,
            review.fact_id,
        )

        if any(not isinstance(value, UUID) or not value.int for value in identities):
            raise InvalidBarrierReviewException()

        evidence = (review.evidence_id, review.evidence_fact_id)

        if evidence != (None, None) and any(
            not isinstance(value, UUID) or not value.int for value in evidence
        ):
            raise InvalidBarrierReviewException()

        if (
            review.command_id == review.original_command_id
            or review.event_id == review.original_event_id
            or type(review.quarantine_version) is not int
            or not 0 <= review.quarantine_version < 2**63
            or not isinstance(review.processed_at, datetime)
            or review.processed_at.utcoffset() is None
            or not isinstance(review.message_sha256, str)
            or not re.fullmatch("[0-9a-f]{64}", review.message_sha256)
        ):
            raise InvalidBarrierReviewException()

        if not cls._eligible(review):
            raise InvalidBarrierReviewException()

    @staticmethod
    def _eligible(review: BarrierReview) -> bool:
        if (
            not isinstance(review.guild_id, str)
            or not is_snowflake(review.guild_id)
            or type(review.stream_position) is not int
            or not 0 <= review.stream_position < 2**64
        ):
            return False

        if review.scope is BarrierScope.GUILD:
            return (
                review.reason is BarrierReviewReason.LEGACY_SNAPSHOT
                and review.stream_position > 0
            )

        return (
            review.scope is BarrierScope.PARTITION
            and review.reason is BarrierReviewReason.DUPLICATE_CHECKPOINT
            and review.evidence_id is None
        )
