import logging
from dataclasses import dataclass
from typing import override

from src.application.command.member.add_member_reconciliation_evidence.command import (
    AddMemberReconciliationEvidenceCommand,
)
from src.application.command.member.review.base import MemberReviewHandler
from src.application.command.member.review.exception import (
    MemberReviewConflictException,
)
from src.domain.event.member_reconciliation import (
    MemberReconciliationEvidenceAddedDomainEvent,
)

logger = logging.getLogger(__name__)


@dataclass(
    slots=True,
    kw_only=True,
)
class AddMemberReconciliationEvidenceCommandHandler(
    MemberReviewHandler[AddMemberReconciliationEvidenceCommand]
):
    @override
    async def handle(self, command: AddMemberReconciliationEvidenceCommand) -> None:
        context = self._log_context(logger, command)

        with context:
            self._validator.validate(command)
            review = await self._load(command)

            if review is None or review.proposal is None or review.key is None:
                raise MemberReviewConflictException()

            if command.evidence_id in review.evidence_ids:
                context.unchanged = True
                return

            if (
                review.result is not None
                or review.loaded_version.value != command.expected_review_version
            ):
                raise MemberReviewConflictException()

            await self._check_sources(
                command, review.proposal, frozenset({command.evidence_id})
            )
            review.observe(
                MemberReconciliationEvidenceAddedDomainEvent(
                    aggregate_id=review.id,
                    key=review.key,
                    decision_id=command.decision_id,
                    evidence_id=command.evidence_id,
                )
            )

            await self._save(review)
