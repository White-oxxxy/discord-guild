from dataclasses import dataclass, replace

from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member_audit.base import GuildMemberAuditAggregate
from src.domain.event.member import GuildMemberDomainEvent
from src.domain.event_store.base import EventStore
from src.domain.factories.member import MemberEventFactory


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberTransitionRecovery:
    _positions: DirectoryPositionReader
    _event_store: EventStore

    async def has_missing_predecessor(
        self,
        command: ObserveGuildMemberCommand,
        member: GuildMemberAggregate,
    ) -> bool:
        missing_join = command.action == "remove" and member.membership_id is None
        missing_exit = (
            command.action == "add"
            and command.joined_at is not None
            and member.opened_at is not None
            and command.joined_at > member.opened_at
        )

        if not (missing_join or missing_exit):
            return False

        through = await self._positions.applied_position(command.guild_id)

        return command.stream_position > through + 1

    async def recover_departure(
        self,
        command: ObserveGuildMemberCommand,
        member: GuildMemberAggregate,
        latest: int,
    ) -> list[GuildMemberDomainEvent]:
        last = member.last_observation
        period = member.membership_id

        if (
            command.action != "add"
            or command.joined_at is None
            or period is None
            or last is None
            or latest != last.position
            or command.joined_at <= last.observed_at
            or command.stream_position <= last.position + 1
        ):
            return []

        stream = await self._positions.single_member_audit(
            command.guild_id,
            command.user_id,
            after=last.position,
            before=command.stream_position,
        )

        if stream is None:
            return []

        audit = GuildMemberAuditAggregate.rehydrate(
            await self._event_store.load(stream)
        ).evidence

        if (
            audit is None
            or audit.entry.action != "kick"
            or audit.observation.key != last.key
            or not last.position < audit.observation.position < command.stream_position
            or last.observed_at >= audit.entry.audit_created_at
            or audit.observation.observed_at >= command.joined_at
            or not await self._positions.clear_member_interval(
                command.guild_id,
                command.user_id,
                after=last.position,
                before=command.stream_position,
                evidence_id=audit.observation.observation_id,
            )
        ):
            return []

        evidence = replace(
            audit.observation,
            last_confirmed_at=last.observed_at,
            first_conflicting_at=audit.observation.observed_at,
        )

        return MemberEventFactory.departure(member, evidence, period)
