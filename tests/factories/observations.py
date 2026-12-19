from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)


def member_update(
    event: GuildMemberObservedIntegrationEvent,
) -> GuildMemberObservedIntegrationEvent:
    observation_id = uuid4()
    observed_at = event.observed_at + timedelta(seconds=1)

    return replace(
        event,
        action="update",
        source="gateway",
        delivery="live",
        sync_id=None,
        event_id=uuid4(),
        observation_id=observation_id,
        aggregate_id=str(observation_id),
        accurate_at=observed_at,
        observed_at=observed_at,
        stream_position=event.stream_position + 1,
        source_key=f"session-1:{event.stream_position + 1}",
        joined_at=None,
        roles=None,
        discord_profile=None,
        member_profile=None,
    )


def role_update(
    event: GuildRoleObservedIntegrationEvent,
) -> GuildRoleObservedIntegrationEvent:
    observation_id = uuid4()
    observed_at = event.observed_at + timedelta(seconds=1)

    return replace(
        event,
        action="update",
        source="gateway",
        delivery="live",
        sync_id=None,
        event_id=uuid4(),
        observation_id=observation_id,
        aggregate_id=str(observation_id),
        accurate_at=observed_at,
        observed_at=observed_at,
        stream_position=event.stream_position + 1,
        source_key=f"session-1:{event.stream_position + 1}",
    )
