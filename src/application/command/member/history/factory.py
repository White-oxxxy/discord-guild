from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import replace
from functools import partial
from uuid import UUID

from src.application.dto.history import (
    MemberHistoryRevision,
    MemberRoleRevision,
    MembershipRevision,
)
from src.domain.aggregates.member.exception import (
    InvalidFactRevisionException,
    InvalidMemberEventException,
)
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberDiscoveredDomainEvent,
    GuildMemberFactDomainEvent,
    GuildMemberJoinedDomainEvent,
    GuildMemberLeftDomainEvent,
    MemberFactCorrectedDomainEvent,
    MemberFactRevisionDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberFactTimeRevokedDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleDeletedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleEndedWithMembershipDomainEvent,
    MemberRoleRemovedDomainEvent,
)
from src.domain.event_store.base import MEMBER_HISTORY, SequenceEntry
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.validators.member_revision import MemberRevisionValidator


class MemberHistoryFactoryV1:
    @classmethod
    def from_entries(
        cls,
        entries: Sequence[SequenceEntry],
        history: Iterable[DomainEvent],
    ) -> tuple[MemberHistoryRevision, ...]:
        targets = {
            entry.event.fact_id
            for entry in entries
            if isinstance(entry.event, MemberFactRevisionDomainEvent)
        }
        by_fact: dict[UUID, list[DomainEvent]] = defaultdict(list)

        for event in history:
            if isinstance(event, GuildMemberFactDomainEvent) and event.id in targets:
                by_fact[event.id].append(event)

            elif (
                isinstance(event, MemberFactRevisionDomainEvent)
                and event.fact_id in targets
            ):
                by_fact[event.fact_id].append(event)

        return tuple(
            cls.from_entry(entry, by_fact[entry.event.fact_id])
            if isinstance(entry.event, MemberFactRevisionDomainEvent)
            else cls.from_entry(entry)
            for entry in entries
        )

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
                event, (GuildMemberFactDomainEvent, MemberFactRevisionDomainEvent)
            )
            or event.observation.key.guild_id.value != entry.sequence_key
        ):
            raise CorruptedStreamException()

        if isinstance(event, GuildMemberFactDomainEvent):
            return cls._from_fact(event, entry)

        original = None
        previous = []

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
                isinstance(prior, MemberFactRevisionDomainEvent)
                and prior.fact_id == event.fact_id
            ):
                previous.append(prior)

        if original is None:
            raise CorruptedStreamException()

        occurred_at = original.occurred_at
        time_event_id = original.id if occurred_at is not None else None
        evidence: list[UUID] = []
        retracted = False

        for revision in (*previous, event):
            if (
                retracted
                or revision.membership_id != original.membership_id
                or revision.observation.key != original.observation.key
                or revision.revision != len(evidence) + 2
                or revision.observation.observation_id
                == original.observation.observation_id
                or revision.observation.observation_id in evidence
            ):
                raise CorruptedStreamException()

            try:
                MemberRevisionValidator.validate_target(revision, original)
            except InvalidFactRevisionException as error:
                raise CorruptedStreamException() from error

            evidence.append(revision.observation.observation_id)

            if isinstance(
                revision,
                (MemberFactCorrectedDomainEvent, MemberFactTimeConfirmedDomainEvent),
            ):
                occurred_at = revision.occurred_at
                time_event_id = revision.id

            elif isinstance(revision, MemberFactTimeRevokedDomainEvent):
                if time_event_id is None or revision.time_event_id != time_event_id:
                    raise CorruptedStreamException()

                occurred_at = None
                time_event_id = None

            else:
                retracted = True

        result = replace(
            cls._from_fact(original, entry),
            revision=event.revision,
            aggregate_version=event.aggregate_version.value,
            occurred_at=occurred_at,
            supporting_observation_ids=tuple(evidence),
            correction_reason=event.event_name,
            retracted=retracted,
        )

        if occurred_at is not None:
            if isinstance(result, MembershipRevision) and result.action == "discovered":
                return replace(result, action="joined")

            if isinstance(result, MemberRoleRevision) and result.action == "initial":
                return replace(result, action="assigned")

        return result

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
