from dataclasses import replace
from datetime import timedelta
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from dishka import AsyncContainer

from src.application.command.member.observations import MemberObservationFactory
from src.application.command.member.observe_guild_member.handler import (
    ObserveGuildMemberCommandHandler,
)
from src.application.command.member.validator import MemberCommandValidator
from src.domain.values.profile.base import UNSET, DiscordProfile, MemberProfile
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    ObservedDiscordProfile,
    ObservedMemberProfile,
    ObservedMemberRoles,
    ObservedProfileText,
)
from src.infra.adapters.observations.member.factory import MemberCommandFactory
from src.infra.adapters.observations.member.handler import MemberObservedHandler


async def test_profile_fields(
    container: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    factory = await container.get(MemberCommandFactory)
    occurred_at = member_observed.observed_at - timedelta(seconds=1)
    event = replace(
        member_observed,
        member_profile=ObservedMemberProfile(
            nickname=ObservedProfileText(value=None),
            banner_hash=ObservedProfileText(value="guild-banner"),
            occurred_at=occurred_at,
        ),
    )
    command = factory.to_command(event)

    assert command.member_profile is not None
    assert command.member_profile == MemberProfile(
        nickname=None, banner_hash="guild-banner"
    )
    assert command.member_profile.avatar_hash is UNSET
    assert command.member_profile_occurred_at == occurred_at
    assert command.discord_profile == DiscordProfile(
        username="alice", global_name=None, is_bot=False
    )
    assert command.discord_profile_occurred_at is None
    assert command.role_ids == ("33", "44")
    assert command.stream_position == event.stream_position

    assert factory.to_command(replace(event, roles=None)).role_ids is None
    assert (
        factory.to_command(
            replace(event, roles=ObservedMemberRoles(role_ids=()))
        ).role_ids
        == ()
    )


async def test_reject_invalid_observation(
    container: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    factory = await container.get(MemberCommandFactory)

    store = AsyncMock()
    handler = MemberObservedHandler(
        _confirm=AsyncMock(),
        _factory=factory,
        _observe=ObserveGuildMemberCommandHandler(
            _observations=MemberObservationFactory(),
            _event_store=store,
            _member_roles=AsyncMock(),
            _positions=AsyncMock(),
            _validator=MemberCommandValidator(),
            _late=AsyncMock(),
            _recovery=AsyncMock(),
            _event_bus=AsyncMock(),
        ),
    )

    for event in (
        replace(member_observed, event_id=UUID(int=0)),
        replace(member_observed, event_version=True),
        replace(
            member_observed,
            accurate_at=member_observed.accurate_at.replace(tzinfo=None),
        ),
        replace(member_observed, aggregate_id=str(uuid4())),
        replace(member_observed, aggregate_version=1),
        replace(member_observed, stream_position=0),
        replace(member_observed, discord_profile=ObservedDiscordProfile()),
        replace(member_observed, member_profile=ObservedMemberProfile()),
        replace(
            member_observed,
            discord_profile=ObservedDiscordProfile(
                username="alice",
                occurred_at=member_observed.observed_at + timedelta(seconds=1),
            ),
        ),
    ):
        with pytest.raises(InboxMessageRejectedException) as error:
            await handler.handle(event)

        assert error.value.event_id == event.event_id

    store.get_or_create_stream.assert_not_awaited()
