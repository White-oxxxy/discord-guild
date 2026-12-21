from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.application.command.base import BaseCommand


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class FinishMemberReconciliationCommand(BaseCommand):
    guild_id: str
    user_id: str
    decision_id: UUID
    expected_review_version: int
    expected_evidence_version: int
    decided_at: datetime
