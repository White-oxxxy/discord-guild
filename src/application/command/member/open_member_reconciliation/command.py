from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal
from uuid import UUID

from src.application.command.base import BaseCommand
from src.domain.uuid7 import uuid7_native


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class OpenMemberReconciliationCommand(BaseCommand):
    guild_id: str
    user_id: str
    decision_id: UUID = field(default_factory=uuid7_native)
    fact_id: UUID
    expected_member_version: int
    action: Literal["correct", "retract", "complete_role_endings"]
    evidence_ids: frozenset[UUID]
    occurred_at: datetime | None = None
