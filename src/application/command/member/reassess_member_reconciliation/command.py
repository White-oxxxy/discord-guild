from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.application.command.base import BaseCommand


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReassessMemberReconciliationCommand(BaseCommand):
    guild_id: str
    user_id: str
    decision_id: UUID
    result_event_id: UUID
    trigger_event_id: UUID
    decided_at: datetime
