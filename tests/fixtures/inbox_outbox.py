import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from dishka import AsyncContainer
from sqlalchemy.ext.asyncio import AsyncEngine

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper, OutboxEventMapper
from src.infra.adapters.inbox_outbox.processors.inbox import (
    InboxPollResult,
    InboxProcessor,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildDirectorySyncObservedIntegrationEvent,
    GuildMemberAuditObservedIntegrationEvent,
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
    ObservedDiscordProfile,
    ObservedMemberProfile,
    ObservedMemberRoles,
    ObservedProfileText,
)
from src.infra.adapters.message_broker.integration_events.discord_profile import (
    DiscordProfileSnapshotIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMemberRoles,
    GuildMembershipEndedIntegrationEvent,
    GuildMemberSnapshotIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
    HistoryGap,
    HistoryGapInterval,
)
from tests.ioc.database import engine_provider


@pytest.fixture
async def queue_request(
    migration_engine: AsyncEngine,
    shared_queue_database: str | None,
    prepared_queue_engine: AsyncEngine | None,
) -> AsyncIterator[AsyncContainer]:
    if shared_queue_database is None and prepared_queue_engine is None:
        await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as scope,
    ):
        yield scope


@pytest.fixture
async def incoming(container: AsyncContainer) -> InboxEventMapper:
    return await container.get(InboxEventMapper)


@pytest.fixture
async def outgoing(container: AsyncContainer) -> OutboxEventMapper:
    return await container.get(OutboxEventMapper)


@pytest.fixture
def member_observed() -> GuildMemberObservedIntegrationEvent:
    observation_id = uuid4()
    observed_at = datetime(2026, 12, 2, tzinfo=UTC)

    return GuildMemberObservedIntegrationEvent(
        aggregate_id=str(observation_id),
        observation_id=observation_id,
        accurate_at=observed_at,
        observed_at=observed_at,
        guild_id="11",
        user_id="22",
        source="gateway",
        source_key="session-1:42",
        delivery="live",
        stream_position=2**40,
        action="add",
        roles=ObservedMemberRoles(role_ids=("33", "44")),
        discord_profile=ObservedDiscordProfile(
            username="alice",
            global_name=ObservedProfileText(value=None),
            is_bot=False,
        ),
        member_profile=ObservedMemberProfile(
            nickname=ObservedProfileText(value="Alice"),
        ),
    )


@pytest.fixture
def member_audit(
    member_observed: GuildMemberObservedIntegrationEvent,
) -> GuildMemberAuditObservedIntegrationEvent:
    observation_id = uuid4()
    observed_at = member_observed.observed_at + timedelta(days=1)

    return GuildMemberAuditObservedIntegrationEvent(
        aggregate_id=str(observation_id),
        observation_id=observation_id,
        accurate_at=observed_at,
        observed_at=observed_at,
        guild_id="11",
        user_id="22",
        source="audit",
        source_key="11:55",
        delivery="import",
        stream_position=member_observed.stream_position + 10,
        action="role_update",
        audit_entry_id="55",
        audit_created_at=member_observed.observed_at + timedelta(seconds=1),
        added_role_ids=("66",),
        removed_role_ids=("44",),
    )


@pytest.fixture
def role_observed() -> GuildRoleObservedIntegrationEvent:
    observation_id = uuid4()
    observed_at = datetime(2026, 12, 2, tzinfo=UTC)

    return GuildRoleObservedIntegrationEvent(
        aggregate_id=str(observation_id),
        observation_id=observation_id,
        accurate_at=observed_at,
        observed_at=observed_at,
        guild_id="11",
        role_id="33",
        source="gateway",
        source_key="session-1:42",
        delivery="live",
        stream_position=2**40,
        action="create",
        name="Moderators",
        position=0,
    )


@pytest.fixture
def member_snapshot() -> GuildMemberSnapshotIntegrationEvent:
    return GuildMemberSnapshotIntegrationEvent(
        aggregate_id=str(uuid4()),
        aggregate_version=1,
        guild_id="11",
        user_id="22",
        membership_id=uuid4(),
        valid_from=datetime(2026, 12, 2, tzinfo=UTC),
        nickname="Alice",
        roles=GuildMemberRoles(role_ids=("33", "44")),
    )


@pytest.fixture
def profile_snapshot(
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
) -> DiscordProfileSnapshotIntegrationEvent:
    return DiscordProfileSnapshotIntegrationEvent(
        aggregate_id=str(uuid4()),
        aggregate_version=1,
        user_id=member_snapshot.user_id,
        valid_from=member_snapshot.valid_from,
        username="alice",
    )


@pytest.fixture
def audit_departure(
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
) -> GuildMembershipEndedIntegrationEvent:
    return GuildMembershipEndedIntegrationEvent(
        aggregate_id=member_snapshot.aggregate_id,
        aggregate_version=member_snapshot.aggregate_version + 1,
        guild_id=member_snapshot.guild_id,
        user_id=member_snapshot.user_id,
        membership_id=member_snapshot.membership_id,
        end_observed_at=member_snapshot.valid_from + timedelta(hours=1),
        end_reason="audit",
    )


@pytest.fixture
def coverage_changed() -> CollectionCoverageChangedIntegrationEvent:
    start = datetime(2026, 12, 1, tzinfo=UTC)
    opened_at = datetime(2026, 12, 2, tzinfo=UTC)

    return CollectionCoverageChangedIntegrationEvent(
        aggregate_id=str(uuid4()),
        aggregate_version=1,
        guild_id="11",
        activity_family="membership",
        stream_position=0,
        tracking_started_at=start,
        checked_through_at=opened_at,
        gap=HistoryGap(
            gap_id=uuid4(),
            reason="gateway_disconnect",
            status="open",
            opened_at=opened_at,
            remaining=(HistoryGapInterval(start_at=opened_at),),
        ),
    )


@pytest.fixture
def directory_sync() -> GuildDirectorySyncObservedIntegrationEvent:
    observation_id = uuid4()
    sync_id = uuid4()
    observed_at = datetime(2026, 12, 2, tzinfo=UTC)

    return GuildDirectorySyncObservedIntegrationEvent(
        aggregate_id=str(observation_id),
        observation_id=observation_id,
        accurate_at=observed_at,
        observed_at=observed_at,
        guild_id="11",
        source="reconciliation",
        source_key=f"{sync_id}:started",
        delivery="import",
        stream_position=2**40,
        sync_id=sync_id,
        scope="roles",
        status="started",
    )


async def process_after_rollback(processor: InboxProcessor) -> InboxPollResult:
    status = await processor.process_next()
    if status is None:
        await asyncio.sleep(0.5)
        status = await processor.process_next()

    return status
