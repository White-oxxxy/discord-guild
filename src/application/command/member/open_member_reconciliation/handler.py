import logging
from dataclasses import dataclass
from typing import override

from src.application.command.member.open_member_reconciliation.command import (
    OpenMemberReconciliationCommand,
)
from src.application.command.member.review.base import MemberReviewHandler
from src.application.command.member.review.exception import (
    MemberReviewConflictException,
)
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.event.member_reconciliation import MemberReconciliationOpenedDomainEvent

logger = logging.getLogger(__name__)


@dataclass(
    slots=True,
    kw_only=True,
)
class OpenMemberReconciliationCommandHandler(
    MemberReviewHandler[OpenMemberReconciliationCommand]
):
    @override
    async def handle(self, command: OpenMemberReconciliationCommand) -> None:
        context = self._log_context(logger, command)

        with context:
            self._validator.validate(command)
            proposal = self._validator.proposal(command)
            existing = await self._load(command)

            if existing is not None:
                if existing.proposal != proposal:
                    raise MemberReviewConflictException()

                context.unchanged = True
                return

            history, target, evidence = await self._load_sources(command, proposal)
            self._validator.validate_sources(
                target, history, evidence, proposal.evidence_ids
            )
            versions = self._source_versions(command, history, evidence)

            stream = await self._event_store.get_or_create_stream(self._key(command))
            review = MemberReconciliationAggregate(id=stream)
            review.observe(
                MemberReconciliationOpenedDomainEvent(
                    aggregate_id=stream,
                    key=target.observation.key,
                    decision_id=command.decision_id,
                    proposal=proposal,
                )
            )

            await self._save(review, versions)
