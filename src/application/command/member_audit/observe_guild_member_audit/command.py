from dataclasses import dataclass

from src.application.command.observation import ObservationCommand
from src.domain.values.member.base import MemberAuditEntry


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ObserveGuildMemberAuditCommand(ObservationCommand):
    user_id: str
    entry: MemberAuditEntry
