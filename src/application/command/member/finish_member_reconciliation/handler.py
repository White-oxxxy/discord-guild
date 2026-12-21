import logging
from dataclasses import dataclass
from typing import override

from src.application.command.member.finish_member_reconciliation.command import (
    FinishMemberReconciliationCommand,
)
from src.application.command.member.review.decision import MemberDecisionHandler

logger = logging.getLogger(__name__)


@dataclass(
    slots=True,
    kw_only=True,
)
class FinishMemberReconciliationCommandHandler(
    MemberDecisionHandler[FinishMemberReconciliationCommand]
):
    @override
    async def handle(self, command: FinishMemberReconciliationCommand) -> None:
        context = self._log_context(logger, command)

        with context:
            self._validator.validate(command)
            context.unchanged = not await self._decide(command)
