from src.application.command.member.snapshots import SnapshotFactory
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.factories.member import MemberEventFactory
from src.domain.values.member.base import MemberKey
from src.domain.values.profile.base import MemberProfile
from tests.factories.history import observation, roles


def test_snapshot_keeps_member_state_after_departure(
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    first = observation(member_key, 1)
    profile = MemberProfile(nickname="Alice")

    for event in MemberEventFactory.from_observation(
        member,
        first,
        joined=True,
        roles=roles("33"),
        profile=profile,
    ):
        member.observe(event)

    snapshot = SnapshotFactory.from_member(
        member,
        valid_from=first.observed_at,
        sync_id=None,
    )

    for event in MemberEventFactory.departure(
        member,
        observation(member_key, 2),
        snapshot.membership_id,
    ):
        member.observe(event)

    assert member.membership_id is None
    assert member.profile is None and member.roles is None

    assert snapshot.aggregate_id == member.id.value
    assert snapshot.aggregate_version == 3
    assert snapshot.profile == profile
    assert snapshot.roles == roles("33")
