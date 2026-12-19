from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal
from uuid import UUID

from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class HistoryGapInterval:
    start_at: datetime
    end_at: datetime | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class HistoryGap:
    gap_id: UUID
    reason: str
    status: Literal["open", "recovering", "partial", "restored", "exhausted"]
    opened_at: datetime
    remaining: tuple[HistoryGapInterval, ...]
    resumed_at: datetime | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class HistoryCoverageIntegrationEvent(BaseIntegrationEvent):
    aggregate_version: int = field()
    guild_id: str
    activity_family: Literal["membership", "member_roles", "roles", "audit"]
    stream_position: int
    tracking_started_at: datetime
    checked_through_at: datetime
    gap: HistoryGap | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CollectionCoverageChangedIntegrationEvent(HistoryCoverageIntegrationEvent):
    source_context: Literal["Collector"] = "Collector"
    event_type: Literal["collection.coverage.changed"] = "collection.coverage.changed"
    aggregate_type: Literal["CollectionCoverage"] = "CollectionCoverage"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildHistoryCoverageChangedIntegrationEvent(HistoryCoverageIntegrationEvent):
    source_context: Literal["GuildDirectory"] = "GuildDirectory"
    event_type: Literal["guild.history.coverage_changed"] = (
        "guild.history.coverage_changed"
    )
    aggregate_type: Literal["GuildHistoryCoverage"] = "GuildHistoryCoverage"
