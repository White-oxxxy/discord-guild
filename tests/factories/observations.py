from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

from src.infra.adapters.message_broker.integration_events.directory_observation import (
    DirectoryObservation,
    GuildDirectorySyncObservedIntegrationEvent,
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


def finish_sync(
    start: GuildDirectorySyncObservedIntegrationEvent,
    *,
    item_count: int = 0,
    failure_code: str | None = None,
) -> GuildDirectorySyncObservedIntegrationEvent:
    observation_id = uuid4()
    observed_at = start.observed_at + timedelta(seconds=10)
    status = "completed" if failure_code is None else "failed"

    return replace(
        start,
        event_id=uuid4(),
        observation_id=observation_id,
        aggregate_id=str(observation_id),
        accurate_at=observed_at,
        observed_at=observed_at,
        stream_position=start.stream_position + 10,
        source_key=f"{start.sync_id}:{status}",
        status=status,
        item_count=item_count if failure_code is None else None,
        failure_code=failure_code,
    )


def single_member_sync(
    member: GuildMemberObservedIntegrationEvent,
    *,
    after: DirectoryObservation,
) -> tuple[
    GuildDirectorySyncObservedIntegrationEvent,
    GuildMemberObservedIntegrationEvent,
    GuildDirectorySyncObservedIntegrationEvent,
]:
    sync_id = uuid4()
    observation_id = uuid4()
    started_at = after.observed_at + timedelta(seconds=1)
    observed_at = started_at + timedelta(seconds=1)

    start = GuildDirectorySyncObservedIntegrationEvent(
        aggregate_id=str(observation_id),
        observation_id=observation_id,
        accurate_at=started_at,
        observed_at=started_at,
        guild_id=member.guild_id,
        source="reconciliation",
        source_key=f"{sync_id}:started",
        delivery="import",
        stream_position=after.stream_position + 1,
        sync_id=sync_id,
        scope="members",
        status="started",
    )
    snapshot = replace(
        member_update(member),
        action="snapshot",
        source="reconciliation",
        source_key=f"{sync_id}:member:{member.user_id}:snapshot",
        delivery="import",
        accurate_at=observed_at,
        observed_at=observed_at,
        stream_position=start.stream_position + 1,
        sync_id=sync_id,
        roles=member.roles,
    )
    finish = replace(
        finish_sync(start, item_count=1),
        stream_position=snapshot.stream_position + 1,
    )

    return start, snapshot, finish
