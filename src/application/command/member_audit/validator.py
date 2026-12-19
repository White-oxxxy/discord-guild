from src.application.command.member_audit.observe_guild_member_audit.command import (
    ObserveGuildMemberAuditCommand,
)
from src.application.command.member_audit.observe_guild_member_audit.exception import (
    InvalidObservationException,
)
from src.application.command.validator import validate_observation
from src.domain.values.member.base import MemberAuditEntry


def validate_member_audit(command: ObserveGuildMemberAuditCommand) -> None:
    validate_observation(command, InvalidObservationException, command.user_id)

    if (
        command.source != "audit"
        or command.sync_id is not None
        or not isinstance(command.entry, MemberAuditEntry)
        or command.source_key != f"{command.guild_id}:{command.entry.audit_entry_id}"
        or command.entry.audit_created_at > command.observed_at
    ):
        raise InvalidObservationException()
