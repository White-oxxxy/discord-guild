from src.application.command.member.observations import MemberObservationFactory
from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.application.command.member.revise_member_history.command import (
    ReviseMemberHistoryCommand,
)
from src.application.command.member_audit.observe_guild_member_audit.command import (
    ObserveGuildMemberAuditCommand,
)
from src.domain.uuid7 import uuid7_native
from src.domain.values.guild_role.base import RoleKey
from src.domain.values.member.base import Delivery, MemberAuditEntry, MemberKey, Source
from tests.factories.history import observation, role_observation


def test_command_and_profile_keep_source_metadata(member_key: MemberKey) -> None:
    factory = MemberObservationFactory()
    seen = observation(member_key, 6)
    member = ObserveGuildMemberCommand(
        guild_id="11",
        user_id="22",
        source="gateway",
        source_key="session:6",
        action="update",
        delivery="live",
        observation_id=seen.observation_id,
        stream_position=seen.position,
        observed_at=seen.observed_at,
    )
    audit = ObserveGuildMemberAuditCommand(
        guild_id="11",
        user_id="22",
        source="audit",
        source_key="11:44",
        delivery="resume",
        observation_id=uuid7_native(),
        stream_position=7,
        observed_at=seen.observed_at,
        entry=MemberAuditEntry(
            audit_entry_id="44",
            audit_created_at=seen.observed_at,
            action="kick",
        ),
    )
    revision = ReviseMemberHistoryCommand(
        guild_id="11",
        user_id="22",
        source="reconciliation",
        source_key="review:1",
        delivery="import",
        observation_id=uuid7_native(),
        stream_position=8,
        observed_at=seen.observed_at,
        expected_version=1,
        fact_id=uuid7_native(),
        action="correct",
        occurred_at=seen.observed_at,
    )

    for command in (member, audit, revision):
        result = factory.from_command(command)
        assert result.key == member_key
        assert result.position == command.stream_position
        assert result.source is Source(command.source)
        assert result.delivery is Delivery(command.delivery)
        assert result.observation_id == command.observation_id
        assert result.observed_at == command.observed_at

    profile = factory.to_profile(factory.from_command(member))
    assert profile.user_id == member_key.user_id
    assert profile.observation_id == seen.observation_id
    assert profile.source is seen.source
    assert profile.delivery is seen.delivery
    assert profile.observed_at == seen.observed_at


def test_role_deletion_keeps_role_observation_metadata(
    member_key: MemberKey,
    role_key: RoleKey,
) -> None:
    deletion = role_observation(role_key, 13)
    result = MemberObservationFactory().from_role(member_key, deletion)

    assert result.key == member_key
    assert result.position == deletion.stream_position
    assert result.observation_id == deletion.observation_id
    assert result.source is deletion.source
    assert result.delivery is deletion.delivery
    assert result.observed_at == deletion.observed_at
