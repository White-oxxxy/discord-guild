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
from src.domain.aggregates.member_reconciliation.exception import (
    ReconciliationConflictException,
)
from src.domain.event.member_reconciliation import (
    MemberReconciliationEvidenceAddedDomainEvent,
)
from src.domain.validators.member_reconciliation import MemberReconciliationValidator

logger = logging.getLogger(__name__)


@dataclass(
    slots=True,
    kw_only=True,
)
class AddMemberReconciliationEvidenceCommandHandler(
    MemberReviewHandler[AddMemberReconciliationEvidenceCommand]
):
    _context_validator: MemberReconciliationValidator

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

            history, target, evidence = await self._load_sources(
                command, review.proposal
            )

            try:
                self._context_validator.validate_review_context(review, history, ())
            except ReconciliationConflictException as error:
                raise MemberReviewConflictException() from error

            self._validator.validate_sources(
                target, history, evidence, frozenset({command.evidence_id})
            )
            versions = self._source_versions(command, history, evidence)

            review.observe(
                MemberReconciliationEvidenceAddedDomainEvent(
                    aggregate_id=review.id,
                    key=review.key,
                    decision_id=command.decision_id,
                    evidence_id=command.evidence_id,
                )
            )

            await self._save(review, versions)
