from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from src.domain.aggregates.coverage.base import GuildHistoryCoverageAggregate
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.profile.base import DiscordProfileAggregate
from src.domain.aggregates.role.base import GuildRoleAggregate
from src.domain.event.coverage import GuildHistoryCoverageChangedDomainEvent
from src.domain.policies.member_evidence import MemberEvidencePolicy
from src.domain.validators.member_reconciliation import MemberReconciliationValidator
from src.domain.values.coverage.base import (
    CoverageKey,
    GapInterval,
    GapStatus,
    HistoryCheckpoint,
    HistoryFamily,
    HistoryGap,
)
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.guild_role.base import RoleKey
from src.domain.values.member.base import MemberKey
from src.domain.values.role import RoleDiscordIdValue
from src.domain.values.user import UserDiscordIdValue


@pytest.fixture
def member_key() -> MemberKey:
    return MemberKey(
        guild_id=GuildDiscordIdValue("11"),
        user_id=UserDiscordIdValue("22"),
    )


@pytest.fixture
def member() -> GuildMemberAggregate:
    return GuildMemberAggregate(id=GuildMemberAggregate.new_stream_id())


@pytest.fixture
def profile() -> DiscordProfileAggregate:
    return DiscordProfileAggregate(id=DiscordProfileAggregate.new_stream_id())


@pytest.fixture
def coverage() -> GuildHistoryCoverageAggregate:
    return GuildHistoryCoverageAggregate(
        id=GuildHistoryCoverageAggregate.new_stream_id()
    )


@pytest.fixture
def coverage_event(
    coverage: GuildHistoryCoverageAggregate,
    checkpoint: HistoryCheckpoint,
) -> GuildHistoryCoverageChangedDomainEvent:
    return GuildHistoryCoverageChangedDomainEvent(
        aggregate_id=coverage.id,
        key=CoverageKey(
            guild_id=GuildDiscordIdValue("11"),
            family=HistoryFamily.MEMBER_ROLES,
        ),
        checkpoint=checkpoint,
    )


@pytest.fixture
def checkpoint() -> HistoryCheckpoint:
    start = datetime(2026, 12, 1, tzinfo=UTC)

    return HistoryCheckpoint(
        tracking_started_at=start,
        checked_through_at=start + timedelta(days=1),
        stream_position=42,
    )


@pytest.fixture
def gap(checkpoint: HistoryCheckpoint) -> HistoryGap:
    start = checkpoint.tracking_started_at + timedelta(hours=1)

    return HistoryGap(
        gap_id=uuid4(),
        reason="gateway_disconnect",
        status=GapStatus.OPEN,
        opened_at=start,
        remaining=(GapInterval(start_at=start),),
    )


@pytest.fixture
def role_key() -> RoleKey:
    return RoleKey(
        guild_id=GuildDiscordIdValue("11"),
        role_id=RoleDiscordIdValue("33"),
    )


@pytest.fixture
def role() -> GuildRoleAggregate:
    return GuildRoleAggregate(id=GuildRoleAggregate.new_stream_id())


@pytest.fixture
def evidence_policy() -> MemberEvidencePolicy:
    return MemberEvidencePolicy(_validator=MemberReconciliationValidator())
