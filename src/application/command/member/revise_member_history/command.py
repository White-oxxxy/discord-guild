from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from uuid import UUID

from src.application.command.observation import ObservationCommand


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReviseMemberHistoryCommand(ObservationCommand):
    user_id: str
    fact_id: UUID
    expected_version: int
    action: Literal["correct", "retract", "complete_role_endings"]
    occurred_at: datetime | None = None
