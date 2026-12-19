from dataclasses import replace
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from dishka import AsyncContainer

from src.application.command.coverage.observe_coverage.handler import (
    ObserveCoverageCommandHandler,
)
from src.domain.event_store.base import EventStore
from src.domain.values.coverage.base import GapStatus, HistoryFamily
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
    HistoryGapInterval,
)
from src.infra.adapters.observations.coverage.factory import CoverageCommandFactory
from src.infra.adapters.observations.coverage.handler import CoverageChangedHandler


async def test_coverage_contract_mapping(
    container: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
) -> None:
    factory = await container.get(CoverageCommandFactory)
    command = factory.to_command(coverage_changed)

    assert command.observation_id == coverage_changed.event_id
    assert command.guild_id == coverage_changed.guild_id
    assert command.family is HistoryFamily.MEMBERSHIP
    assert command.checkpoint.collector_version == 1
    assert command.checkpoint.stream_position == 0
    assert command.gap is not None and coverage_changed.gap is not None
    assert command.gap.gap_id == coverage_changed.gap.gap_id
    assert command.gap.status is GapStatus.OPEN
    assert command.gap.remaining[0].start_at == coverage_changed.gap.opened_at


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("source_context", "GuildDirectory"),
        ("event_type", "guild.history.coverage_changed"),
        ("event_version", 2),
        ("aggregate_type", "GuildHistoryCoverage"),
        ("aggregate_id", " "),
        ("aggregate_version", 0),
        ("aggregate_version", 2**63),
        ("event_id", UUID(int=0)),
        ("guild_id", "0"),
        ("activity_family", "unknown"),
        ("stream_position", -1),
        ("stream_position", True),
        ("stream_position", 2**64),
    ],
)
async def test_invalid_coverage_rejected_before_stream_lookup(
    container: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    field: str,
    value: Any,
) -> None:
    store = AsyncMock(spec=EventStore)
    handler = CoverageChangedHandler(
        _factory=await container.get(CoverageCommandFactory),
        _observe=ObserveCoverageCommandHandler(_event_store=store),
    )
    event = replace(coverage_changed, **{field: value})

    with pytest.raises(InboxMessageRejectedException) as raised:
        await handler.handle(event)

    assert raised.value.event_id == event.event_id
    store.get_or_create_stream.assert_not_awaited()
    store.save.assert_not_awaited()


async def test_invalid_coverage_intervals(
    container: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
) -> None:
    factory = await container.get(CoverageCommandFactory)
    gap = coverage_changed.gap
    assert gap is not None
    start = gap.opened_at

    for interval in (
        HistoryGapInterval(start_at=start, end_at=start),
        HistoryGapInterval(start_at=start - timedelta(seconds=1)),
        HistoryGapInterval(start_at=start.replace(tzinfo=None)),
        HistoryGapInterval(start_at=start, end_at=start + timedelta(seconds=1)),
    ):
        with pytest.raises(InboxMessageRejectedException):
            factory.to_command(
                replace(coverage_changed, gap=replace(gap, remaining=(interval,)))
            )
