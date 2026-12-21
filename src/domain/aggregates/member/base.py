from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from types import MappingProxyType
from typing import override
from uuid import UUID

from src.domain.aggregates.history.base import HistoryAggregate
from src.domain.aggregates.member.exception import InvalidMemberEventException
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    EmptyRolesDiscoveredDomainEvent,
    GuildMemberDomainEvent,
    GuildMemberLeftDomainEvent,
    GuildMemberOpeningDomainEvent,
    GuildMemberProfileChangedDomainEvent,
    MemberFactRevisionDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberFactTimeRevokedDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleCorrectedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleDomainEvent,
    MemberRoleRetractedDomainEvent,
    MembershipCorrectedDomainEvent,
    MembershipRetractedDomainEvent,
)
from src.domain.policies.member import MemberObservationPolicy
from src.domain.policies.profile import ProfileUpdatePolicy
from src.domain.validators.member import MemberHistoryValidator
from src.domain.values.member.base import MemberKey, MemberObservation, MemberRoles
from src.domain.values.profile.base import MemberProfile


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildMemberAggregate(HistoryAggregate):
    stream_name = "guild-member"

    key: MemberKey | None = field(default=None, init=False)
    membership_id: UUID | None = field(default=None, init=False)
    roles: MemberRoles | None = field(default=None, init=False)
    profile: MemberProfile | None = field(default=None, init=False, repr=False)
    _profile_versions: dict[str, datetime] = field(default_factory=dict, init=False)
    last_observation: MemberObservation | None = field(default=None, init=False)
    joined_at: datetime | None = field(default=None, init=False)
    opened_at: datetime | None = field(default=None, init=False)
    opened_position: int | None = field(default=None, init=False)

    _unconfirmed_periods: dict[UUID, tuple[int, int, datetime]] = field(
        default_factory=dict,
        init=False,
        repr=False,
    )

    @property
    def unconfirmed_periods(self) -> Mapping[UUID, tuple[int, int, datetime]]:
        return MappingProxyType(self._unconfirmed_periods)

    def observe(
        self,
        event: GuildMemberDomainEvent,
    ) -> None:
        if not MemberObservationPolicy.accepts(self, event):
            self._check_stream(event)

            if isinstance(event, MemberFactRevisionDomainEvent) and not isinstance(
                event, MemberFactTimeConfirmedDomainEvent
            ):
                MemberHistoryValidator.validate_event(self, event)
            else:
                MemberHistoryValidator.validate_observation(self, event.observation)

            return

        self._apply(event)

    @override
    def _when(
        self,
        event: DomainEvent,
    ) -> None:
        if not isinstance(event, GuildMemberDomainEvent):
            raise InvalidMemberEventException()

        MemberHistoryValidator.validate_event(self, event)

        match event:
            case GuildMemberOpeningDomainEvent():
                self.membership_id = event.membership_id
                self.opened_at = event.observation.observed_at
                self.opened_position = event.observation.position
                self.joined_at = event.occurred_at

            case GuildMemberLeftDomainEvent():
                if (
                    self.joined_at is None
                    and self.opened_at is not None
                    and self.opened_position is not None
                ):
                    self._unconfirmed_periods[event.membership_id] = (
                        self.opened_position,
                        event.observation.position,
                        self.opened_at,
                    )

                self.membership_id = None
                self.opened_at = self.joined_at = None
                self.opened_position = None
                self.roles = None
                self.profile = None
                self._profile_versions.clear()

            case GuildMemberProfileChangedDomainEvent():
                self.profile, self._profile_versions = ProfileUpdatePolicy.merge(
                    self.profile,
                    event.profile,
                    self._profile_versions,
                    event.effective_at,
                )

            case EmptyRolesDiscoveredDomainEvent():
                self.roles = MemberRoles(ids=frozenset())

            case MemberRoleDomainEvent():
                current = self.roles.ids if self.roles is not None else frozenset()

                if isinstance(
                    event,
                    (MemberRoleAssignedDomainEvent, MemberRoleDiscoveredDomainEvent),
                ):
                    self.roles = MemberRoles(ids=current | {event.role_id})
                else:
                    self.roles = MemberRoles(ids=current - {event.role_id})

            case MemberFactTimeRevokedDomainEvent():
                if event.fact_id == self.membership_id:
                    self.joined_at = None

                return

            case MembershipRetractedDomainEvent():
                self._unconfirmed_periods.pop(event.fact_id, None)
                return

            case MemberRoleCorrectedDomainEvent() | MemberRoleRetractedDomainEvent():
                return

            case (
                MemberFactTimeConfirmedDomainEvent() | MembershipCorrectedDomainEvent()
            ):
                if event.fact_id == self.membership_id:
                    self.joined_at = event.occurred_at
                else:
                    self._unconfirmed_periods.pop(event.fact_id, None)

                if isinstance(event, MembershipCorrectedDomainEvent):
                    return

            case _:
                raise InvalidMemberEventException()

        self.key = event.observation.key

        if (
            self.last_observation is None
            or event.observation.position > self.last_observation.position
        ):
            self.last_observation = event.observation
