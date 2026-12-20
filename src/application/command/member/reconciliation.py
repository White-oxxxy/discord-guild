from dataclasses import replace

from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.application.command.member.observe_guild_member.exception import (
    ObservationIdentityConflictException,
)
from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member_audit.base import GuildMemberAuditAggregate
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberDiscoveredDomainEvent,
    GuildMemberDomainEvent,
    GuildMemberLeftDomainEvent,
)
from src.domain.event_store.base import EventStore
from src.domain.factories.member import MemberEventFactory


def needs_predecessor(
    command: ObserveGuildMemberCommand,
    member: GuildMemberAggregate,
) -> bool:
    if command.action == "remove":
        return member.membership_id is None

    return (
        command.action == "add"
        and command.joined_at is not None
        and member.opened_at is not None
        and command.joined_at > member.opened_at
    )


async def reconcile_add(
    command: ObserveGuildMemberCommand,
    history: list[DomainEvent],
    positions: DirectoryPositionReader,
) -> list[DomainEvent]:
    if command.joined_at is None:
        raise ObservationIdentityConflictException()

    for index, event in enumerate(history):
        if not isinstance(event, GuildMemberDomainEvent):
            raise ObservationIdentityConflictException()

        if event.observation.position < command.stream_position:
            if isinstance(event, GuildMemberLeftDomainEvent) and (
                command.joined_at <= event.effective_at
            ):
                raise ObservationIdentityConflictException()

            continue

        if (
            not isinstance(event, GuildMemberDiscoveredDomainEvent)
            or event.observation.observed_at < command.observed_at
            or not await positions.clear_member_interval(
                command.guild_id,
                command.user_id,
                after=command.stream_position,
                before=event.observation.position,
            )
        ):
            raise ObservationIdentityConflictException()

        end = index + 1

        while end < len(history):
            following = history[end]

            if not isinstance(following, GuildMemberDomainEvent) or (
                following.observation != event.observation
            ):
                break

            end += 1

        return history[:end]

    raise ObservationIdentityConflictException()


async def recover_departure(
    command: ObserveGuildMemberCommand,
    member: GuildMemberAggregate,
    positions: DirectoryPositionReader,
    store: EventStore,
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

    stream = await positions.single_member_audit(
        command.guild_id,
        command.user_id,
        after=last.position,
        before=command.stream_position,
    )

    if stream is None:
        return []

    audit = GuildMemberAuditAggregate.rehydrate(await store.load(stream)).evidence

    if (
        audit is None
        or audit.entry.action != "kick"
        or audit.observation.key != last.key
        or not last.position < audit.observation.position < command.stream_position
        or last.observed_at >= audit.entry.audit_created_at
        or audit.observation.observed_at >= command.joined_at
        or not await positions.clear_member_interval(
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
