from adaptix import P
from adaptix.conversion import impl_converter, link_function

from src.application.command.member_audit.observe_guild_member_audit.command import (
    ObserveGuildMemberAuditCommand,
)
from src.domain.values.member.base import MemberAuditEntry
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberAuditObservedIntegrationEvent,
)


def _entry(event: GuildMemberAuditObservedIntegrationEvent) -> MemberAuditEntry:
    return MemberAuditEntry(
        audit_entry_id=event.audit_entry_id,
        audit_created_at=event.audit_created_at,
        action=event.action,
        added_role_ids=event.added_role_ids,
        removed_role_ids=event.removed_role_ids,
    )


class MemberAuditObservationConvertor:
    @staticmethod
    @impl_converter(recipe=[link_function(_entry, P.entry)])
    def to_command(
        event: GuildMemberAuditObservedIntegrationEvent,
    ) -> ObserveGuildMemberAuditCommand: ...
