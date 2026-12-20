from collections.abc import Sequence
from dataclasses import replace
from functools import partial

from src.application.dto.history import (
    MemberHistoryRevision,
    MemberRoleRevision,
    MembershipRevision,
)
from src.domain.aggregates.member.exception import InvalidMemberEventException
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberDiscoveredDomainEvent,
    GuildMemberFactDomainEvent,
    GuildMemberJoinedDomainEvent,
    GuildMemberLeftDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleDeletedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleEndedWithMembershipDomainEvent,
    MemberRoleRemovedDomainEvent,
)
from src.domain.event_store.base import MEMBER_HISTORY, SequenceEntry
from src.domain.event_store.exception import CorruptedStreamException


class MemberHistoryFactoryV1:
    @classmethod
    def from_entry(
        cls,
        entry: SequenceEntry,
        history: Sequence[DomainEvent] = (),
    ) -> MemberHistoryRevision:
        event = entry.event

        if (
            entry.sequence_name != MEMBER_HISTORY
            or event.version != 1
            or not isinstance(
                event, (GuildMemberFactDomainEvent, MemberFactTimeConfirmedDomainEvent)
            )
            or event.observation.key.guild_id.value != entry.sequence_key
        ):
            raise CorruptedStreamException()

        if isinstance(event, GuildMemberFactDomainEvent):
            return cls._from_fact(event, entry)

        original = None
        evidence = []

        for prior in history:
            if (
                prior.aggregate_id != event.aggregate_id
                or prior.aggregate_version >= event.aggregate_version
            ):
                continue

            if (
                isinstance(prior, GuildMemberFactDomainEvent)
                and prior.id == event.fact_id
            ):
                original = prior

            elif (
                isinstance(prior, MemberFactTimeConfirmedDomainEvent)
                and prior.fact_id == event.fact_id
            ):
                evidence.append(prior.observation.observation_id)

        if (
            original is None
            or original.membership_id != event.membership_id
            or original.observation.key != event.observation.key
            or isinstance(original, MemberRoleDiscoveredDomainEvent)
            or event.revision != len(evidence) + 2
        ):
            raise CorruptedStreamException()

        evidence.append(event.observation.observation_id)
        revision = replace(
            cls._from_fact(original, entry),
            revision=event.revision,
            aggregate_version=event.aggregate_version.value,
            occurred_at=event.occurred_at,
            supporting_observation_ids=tuple(evidence),
            correction_reason=event.event_name,
        )

        if isinstance(revision, MembershipRevision) and revision.action == "discovered":
            return replace(revision, action="joined")

        return revision

    @staticmethod
    def _from_fact(
        event: GuildMemberFactDomainEvent,
        entry: SequenceEntry,
    ) -> MemberHistoryRevision:
        observation = event.observation

        match event:
            case GuildMemberDiscoveredDomainEvent():
                create = partial(MembershipRevision, action="discovered")

            case GuildMemberJoinedDomainEvent():
                create = partial(MembershipRevision, action="joined")

            case GuildMemberLeftDomainEvent():
                create = partial(MembershipRevision, action="left")

            case MemberRoleDiscoveredDomainEvent():
                create = partial(
                    MemberRoleRevision, role_id=event.role_id.value, action="initial"
                )

            case MemberRoleAssignedDomainEvent():
                create = partial(
                    MemberRoleRevision, role_id=event.role_id.value, action="assigned"
                )

            case MemberRoleRemovedDomainEvent():
                create = partial(
                    MemberRoleRevision, role_id=event.role_id.value, action="removed"
                )

            case MemberRoleDeletedDomainEvent():
                create = partial(
                    MemberRoleRevision,
                    role_id=event.role_id.value,
                    action="role_deleted",
                )

            case MemberRoleEndedWithMembershipDomainEvent():
                create = partial(
                    MemberRoleRevision,
                    role_id=event.role_id.value,
                    action="membership_ended",
                )

            case _:
                raise InvalidMemberEventException()

        return create(
            guild_id=observation.key.guild_id.value,
            user_id=observation.key.user_id.value,
            membership_id=event.membership_id,
            fact_id=event.id,
            revision=1,
            stream_position=entry.position,
            event_id=entry.id,
            event_version=1,
            aggregate_id=event.aggregate_id.value,
            aggregate_version=event.aggregate_version.value,
            observation_id=observation.observation_id,
            source=observation.source,
            delivery=observation.delivery,
            observed_at=observation.observed_at,
            recorded_at=entry.recorded_at,
            occurred_at=event.occurred_at,
            last_confirmed_at=observation.last_confirmed_at,
            first_conflicting_at=observation.first_conflicting_at,
        )
