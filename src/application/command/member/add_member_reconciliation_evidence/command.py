from dataclasses import dataclass
from uuid import UUID

from src.application.command.base import BaseCommand


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class AddMemberReconciliationEvidenceCommand(BaseCommand):
    guild_id: str
    user_id: str
    decision_id: UUID
    expected_review_version: int
    evidence_id: UUID
