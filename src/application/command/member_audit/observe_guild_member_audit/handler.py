import logging
from dataclasses import dataclass
from typing import override

from src.application.command.member_audit.observe_guild_member_audit.command import (
    ObserveGuildMemberAuditCommand,
)
from src.application.command.member_audit.observe_guild_member_audit.exception import (
    ObservationIdentityConflictException,
)
from src.application.command.member_audit.validator import validate_member_audit
from src.application.command.observation import ObservationHandler
from src.domain.aggregates.member_audit.base import GuildMemberAuditAggregate
from src.domain.aggregates.member_audit.exception import (
    GuildMemberAuditAggregateException,
)
from src.domain.event.member_audit import GuildMemberAuditObservedDomainEvent
from src.domain.event_store.base import AggregateType, StreamKey
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.member.base import Delivery, MemberKey, MemberObservation, Source
from src.domain.values.user import UserDiscordIdValue

logger = logging.getLogger(__name__)


@dataclass(
    slots=True,
    kw_only=True,
)
class ObserveGuildMemberAuditCommandHandler(
    ObservationHandler[ObserveGuildMemberAuditCommand]
):
    @override
    async def handle(self, command: ObserveGuildMemberAuditCommand) -> None:
        context = self._log_context(logger, command, user_discord_id=command.user_id)

        with context:
            validate_member_audit(command)

            key = StreamKey(
                aggregate_type=AggregateType.GUILD_MEMBER_AUDIT,
                guild_id=command.guild_id,
                entity_id=command.entry.audit_entry_id,
            )
            aggregate_id = await self._event_store.get_or_create_stream(key)
            history = await self._event_store.load(aggregate_id)
            audit = (
                GuildMemberAuditAggregate.rehydrate(history)
                if history
                else GuildMemberAuditAggregate(id=aggregate_id)
            )

            observation = MemberObservation(
                key=MemberKey(
                    guild_id=GuildDiscordIdValue(command.guild_id),
                    user_id=UserDiscordIdValue(command.user_id),
                ),
                observation_id=command.observation_id,
                position=command.stream_position,
                observed_at=command.observed_at,
                source=Source.AUDIT,
                delivery=Delivery(command.delivery),
            )
            event = GuildMemberAuditObservedDomainEvent(
                aggregate_id=audit.id,
                observation=observation,
                entry=command.entry,
            )

            try:
                audit.observe(event)

            except GuildMemberAuditAggregateException as err:
                raise ObservationIdentityConflictException() from err

            if audit.current_version == audit.loaded_version:
                context.unchanged = True
                return

            await self._save(command.observation_id, audit)
