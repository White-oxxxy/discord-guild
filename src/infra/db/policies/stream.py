from src.domain.event.coverage import GuildHistoryCoverageChangedDomainEvent
from src.domain.event.directory_sync import GuildDirectorySyncDomainEvent
from src.domain.event.history import HistoryDomainEvent
from src.domain.event.member import GuildMemberDomainEvent
from src.domain.event.member_audit import GuildMemberAuditObservedDomainEvent
from src.domain.event.member_evidence import MemberEvidenceDomainEvent
from src.domain.event.member_reconciliation import MemberReconciliationDomainEvent
from src.domain.event.profile import DiscordProfileDomainEvent
from src.domain.event.role import GuildRoleDomainEvent
from src.domain.event_store.base import AggregateType, StreamKey
from src.infra.db.dto.event_store import StreamKeyParts
from src.infra.db.exception import ModelConversionException


class StreamKeyPolicy:
    @staticmethod
    def for_event(event: HistoryDomainEvent) -> StreamKey:
        match event:
            case DiscordProfileDomainEvent():
                return StreamKey(
                    aggregate_type=AggregateType.DISCORD_PROFILE,
                    entity_id=event.observation.user_id.value,
                )

            case GuildMemberDomainEvent():
                key = event.observation.key

                return StreamKey(
                    aggregate_type=AggregateType.GUILD_MEMBER,
                    guild_id=key.guild_id.value,
                    entity_id=key.user_id.value,
                )

            case MemberEvidenceDomainEvent():
                return StreamKey(
                    aggregate_type=AggregateType.MEMBER_EVIDENCE,
                    guild_id=event.key.guild_id.value,
                    entity_id=event.key.user_id.value,
                )

            case MemberReconciliationDomainEvent():
                return StreamKey(
                    aggregate_type=AggregateType.MEMBER_RECONCILIATION,
                    guild_id=event.key.guild_id.value,
                    entity_id=str(event.decision_id),
                )

            case GuildDirectorySyncDomainEvent():
                return StreamKey(
                    aggregate_type=AggregateType.GUILD_DIRECTORY_SYNC,
                    guild_id=event.observation.guild_id.value,
                    entity_id=str(event.observation.sync_id),
                )

            case GuildMemberAuditObservedDomainEvent():
                return StreamKey(
                    aggregate_type=AggregateType.GUILD_MEMBER_AUDIT,
                    guild_id=event.observation.key.guild_id.value,
                    entity_id=event.entry.audit_entry_id,
                )

            case GuildRoleDomainEvent():
                key = event.observation.key

                return StreamKey(
                    aggregate_type=AggregateType.GUILD_ROLE,
                    guild_id=key.guild_id.value,
                    entity_id=key.role_id.value,
                )

            case GuildHistoryCoverageChangedDomainEvent():
                return StreamKey(
                    aggregate_type=AggregateType.GUILD_HISTORY_COVERAGE,
                    guild_id=event.key.guild_id.value,
                    entity_id=event.key.family.value,
                )

            case _:
                raise ModelConversionException()

    @staticmethod
    def parts(key: StreamKey) -> StreamKeyParts:
        if key.guild_id is None:
            return (key.entity_id,)

        return key.guild_id, key.entity_id
