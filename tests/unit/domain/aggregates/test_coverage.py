from dataclasses import replace
from datetime import timedelta
from unittest.mock import patch
from uuid import uuid4

import pytest

from src.domain.aggregates.coverage.base import GuildHistoryCoverageAggregate
from src.domain.aggregates.coverage.exception import (
    CoverageStreamMismatchException,
    CoverageVersionConflictException,
    HistoryGapNotFoundException,
    InvalidCheckpointException,
    InvalidGapTransitionException,
    InvalidHistoryRangeException,
)
from src.domain.aggregates.exception import DifferentAggregatesEventsInStreamException
from src.domain.event.coverage import GuildHistoryCoverageChangedDomainEvent
from src.domain.policies.coverage import HistoryCoveragePolicy
from src.domain.validators.coverage import HistoryCoverageValidator, require_gap
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.coverage.base import (
    GapInterval,
    GapStatus,
    HistoryCheckpoint,
    HistoryFamily,
    HistoryGap,
)
from src.domain.values.guild import GuildDiscordIdValue


def test_unknown_gap(coverage: GuildHistoryCoverageAggregate) -> None:
    with pytest.raises(HistoryGapNotFoundException):
        require_gap(coverage.gaps, uuid4())


def test_history_requires_checkpoint(
    coverage: GuildHistoryCoverageAggregate,
    coverage_event: GuildHistoryCoverageChangedDomainEvent,
    checkpoint: HistoryCheckpoint,
) -> None:
    start, end = checkpoint.tracking_started_at, checkpoint.checked_through_at

    assert not HistoryCoveragePolicy.covers(coverage, start_at=start, end_at=end)

    coverage.observe(coverage_event)
    coverage.observe(replace(coverage_event))

    assert coverage.key == coverage_event.key
    assert coverage.pull_events() == [coverage_event]
    assert coverage.current_version == AggregateVersion(1)

    assert HistoryCoveragePolicy.covers(coverage, start_at=start, end_at=end)
    assert not HistoryCoveragePolicy.covers(
        coverage,
        start_at=start - timedelta(seconds=1),
        end_at=end,
    )
    assert not HistoryCoveragePolicy.covers(
        coverage,
        start_at=start,
        end_at=end + timedelta(seconds=1),
    )

    with pytest.raises(InvalidHistoryRangeException):
        HistoryCoveragePolicy.covers(coverage, start_at=end, end_at=end)


def test_resume_and_recovery(
    coverage: GuildHistoryCoverageAggregate,
    coverage_event: GuildHistoryCoverageChangedDomainEvent,
    checkpoint: HistoryCheckpoint,
    gap: HistoryGap,
) -> None:
    start, end = checkpoint.tracking_started_at, checkpoint.checked_through_at
    minute = timedelta(minutes=1)
    resumed_at = gap.opened_at + 10 * minute

    coverage.observe(replace(coverage_event, gap=gap))

    assert HistoryCoveragePolicy.covers(coverage, start_at=start, end_at=gap.opened_at)
    assert not HistoryCoveragePolicy.covers(
        coverage,
        start_at=gap.opened_at,
        end_at=end,
    )

    recovering = replace(
        gap,
        status=GapStatus.RECOVERING,
        resumed_at=resumed_at,
        remaining=(GapInterval(start_at=gap.opened_at, end_at=resumed_at),),
    )

    coverage.observe(replace(coverage_event, gap=recovering))

    assert HistoryCoveragePolicy.covers(coverage, start_at=resumed_at, end_at=end)
    assert not HistoryCoveragePolicy.covers(coverage, start_at=start, end_at=end)

    partial = replace(
        recovering,
        status=GapStatus.PARTIAL,
        remaining=(
            GapInterval(start_at=gap.opened_at, end_at=gap.opened_at + minute),
            GapInterval(start_at=resumed_at - minute, end_at=resumed_at),
        ),
    )

    coverage.observe(replace(coverage_event, gap=partial))

    assert HistoryCoveragePolicy.covers(
        coverage,
        start_at=gap.opened_at + minute,
        end_at=resumed_at - minute,
    )
    assert not HistoryCoveragePolicy.covers(
        coverage,
        start_at=gap.opened_at,
        end_at=resumed_at - minute,
    )

    exhausted = replace(partial, status=GapStatus.EXHAUSTED)
    coverage.observe(replace(coverage_event, gap=exhausted))

    progress = replace(checkpoint, stream_position=100)
    coverage.observe(replace(coverage_event, checkpoint=progress))

    history = coverage.pull_events()
    restored = GuildHistoryCoverageAggregate.rehydrate(history)

    assert restored.key == coverage.key
    assert restored.pull_events() == []
    assert require_gap(restored.gaps, gap.gap_id) == exhausted
    assert restored.checkpoint == progress
    assert not HistoryCoveragePolicy.covers(restored, start_at=start, end_at=end)

    update = replace(coverage_event, checkpoint=progress)
    restored.observe(
        replace(update, gap=replace(exhausted, status=GapStatus.RECOVERING))
    )
    restored.observe(
        replace(update, gap=replace(exhausted, status=GapStatus.RESTORED, remaining=()))
    )

    assert HistoryCoveragePolicy.covers(restored, start_at=start, end_at=end)
    assert restored.loaded_version == AggregateVersion(5)
    assert restored.current_version == AggregateVersion(7)

    with pytest.raises(InvalidGapTransitionException):
        restored.observe(replace(update, gap=exhausted))


def test_independent_gaps(
    coverage: GuildHistoryCoverageAggregate,
    coverage_event: GuildHistoryCoverageChangedDomainEvent,
    checkpoint: HistoryCheckpoint,
    gap: HistoryGap,
) -> None:
    coverage.observe(replace(coverage_event, gap=gap))

    resume = gap.opened_at + timedelta(minutes=10)
    partial = replace(
        gap,
        status=GapStatus.PARTIAL,
        resumed_at=resume,
        remaining=(GapInterval(start_at=gap.opened_at, end_at=resume),),
    )

    coverage.observe(replace(coverage_event, gap=partial))

    later = resume + timedelta(hours=2)
    second = replace(
        gap,
        gap_id=uuid4(),
        opened_at=later,
        remaining=(GapInterval(start_at=later),),
    )

    coverage.observe(replace(coverage_event, gap=second))

    restored = replace(gap, status=GapStatus.RESTORED, resumed_at=resume, remaining=())
    coverage.observe(replace(coverage_event, gap=restored))

    assert coverage.gaps == {gap.gap_id: restored, second.gap_id: second}
    assert HistoryCoveragePolicy.covers(
        coverage,
        start_at=checkpoint.tracking_started_at,
        end_at=later,
    )
    assert not HistoryCoveragePolicy.covers(
        coverage,
        start_at=later,
        end_at=checkpoint.checked_through_at,
    )


def test_invalid_progress_is_atomic(
    coverage: GuildHistoryCoverageAggregate,
    coverage_event: GuildHistoryCoverageChangedDomainEvent,
    checkpoint: HistoryCheckpoint,
    gap: HistoryGap,
) -> None:
    coverage.observe(replace(coverage_event, gap=gap))
    (initial,) = coverage.pull_events()
    assert isinstance(initial, GuildHistoryCoverageChangedDomainEvent)

    for invalid in (
        replace(checkpoint, stream_position=0),
        replace(checkpoint, checked_through_at=checkpoint.tracking_started_at),
        replace(checkpoint, tracking_started_at=gap.opened_at),
    ):
        with pytest.raises(InvalidCheckpointException):
            coverage.observe(replace(coverage_event, checkpoint=invalid))

        with pytest.raises(InvalidCheckpointException):
            GuildHistoryCoverageAggregate.rehydrate(
                events=[
                    initial,
                    replace(
                        initial,
                        aggregate_version=AggregateVersion(2),
                        checkpoint=invalid,
                    ),
                ],
            )

    with pytest.raises(CoverageStreamMismatchException):
        GuildHistoryCoverageAggregate.rehydrate(
            [
                initial,
                replace(
                    initial,
                    key=replace(initial.key, family=HistoryFamily.MEMBERSHIP),
                    aggregate_version=AggregateVersion(2),
                ),
            ]
        )

    with pytest.raises(InvalidGapTransitionException):
        coverage.observe(replace(coverage_event, gap=replace(gap, reason="another")))

    assert (
        coverage.current_version == AggregateVersion(1) and coverage.pull_events() == []
    )


def test_missing_or_expanding_gap(
    coverage: GuildHistoryCoverageAggregate,
    coverage_event: GuildHistoryCoverageChangedDomainEvent,
    gap: HistoryGap,
) -> None:
    resumed = gap.opened_at + timedelta(hours=1)
    partial = replace(
        gap,
        status=GapStatus.PARTIAL,
        resumed_at=resumed,
        remaining=(
            GapInterval(start_at=gap.opened_at, end_at=resumed - timedelta(minutes=2)),
        ),
    )

    with pytest.raises(InvalidGapTransitionException):
        coverage.observe(replace(coverage_event, gap=partial))

    coverage.observe(replace(coverage_event, gap=gap))
    coverage.observe(replace(coverage_event, gap=partial))

    with pytest.raises(InvalidGapTransitionException):
        expanded = replace(
            partial,
            remaining=(GapInterval(start_at=gap.opened_at, end_at=resumed),),
        )
        coverage.observe(replace(coverage_event, gap=expanded))

    assert coverage.gaps[gap.gap_id] == partial


def test_foreign_stream_is_rejected_before_duplicate_check(
    coverage: GuildHistoryCoverageAggregate,
    coverage_event: GuildHistoryCoverageChangedDomainEvent,
) -> None:
    coverage.observe(coverage_event)

    with pytest.raises(DifferentAggregatesEventsInStreamException):
        coverage.observe(replace(coverage_event, aggregate_id=coverage.new_stream_id()))

    for key in (
        replace(coverage_event.key, guild_id=GuildDiscordIdValue("22")),
        replace(coverage_event.key, family=HistoryFamily.AUDIT),
    ):
        with pytest.raises(CoverageStreamMismatchException):
            coverage.observe(replace(coverage_event, key=key))

    assert coverage.key == coverage_event.key
    assert coverage.pull_events() == [coverage_event]


def test_replay_skips_policy_and_preserves_gap_when_checkpoint_advances(
    coverage: GuildHistoryCoverageAggregate,
    coverage_event: GuildHistoryCoverageChangedDomainEvent,
    gap: HistoryGap,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    opened = replace(coverage_event, gap=gap)
    coverage.observe(opened)
    coverage.observe(replace(opened))

    progress = replace(
        opened,
        checkpoint=replace(opened.checkpoint, stream_position=100),
    )
    coverage.observe(progress)

    history = coverage.pull_events()
    assert history == [opened, progress]

    monkeypatch.delattr(HistoryCoveragePolicy, "accepts")
    restored = GuildHistoryCoverageAggregate.rehydrate(history)

    assert restored.key == opened.key
    assert restored.checkpoint == progress.checkpoint
    assert restored.gaps == {gap.gap_id: gap}
    assert restored.current_version == restored.loaded_version == AggregateVersion(2)
    assert restored.pull_events() == []


def test_coverage_validates_stream_on_duplicate_and_replay(
    coverage: GuildHistoryCoverageAggregate,
    coverage_event: GuildHistoryCoverageChangedDomainEvent,
) -> None:
    with patch.object(
        HistoryCoverageValidator,
        "validate_event",
        wraps=HistoryCoverageValidator.validate_event,
    ) as validate:
        coverage.observe(coverage_event)
        validate.assert_called_once_with(None, coverage_event)

    foreign = replace(
        coverage_event,
        key=replace(coverage_event.key, family=HistoryFamily.AUDIT),
        aggregate_version=coverage.current_version.bump(),
    )

    with pytest.raises(CoverageStreamMismatchException):
        coverage.observe(foreign)

    with pytest.raises(CoverageStreamMismatchException):
        GuildHistoryCoverageAggregate.rehydrate([coverage_event, foreign])

    assert coverage.pull_events() == [coverage_event]


@pytest.mark.parametrize("version", [None, 1, 3])
def test_collector_version_cannot_skip_or_reset_during_replay(
    coverage: GuildHistoryCoverageAggregate,
    coverage_event: GuildHistoryCoverageChangedDomainEvent,
    version: int | None,
) -> None:
    first = replace(
        coverage_event,
        checkpoint=replace(coverage_event.checkpoint, collector_version=1),
    )
    coverage.observe(first)
    invalid = replace(
        first,
        aggregate_version=first.aggregate_version.bump(),
        checkpoint=replace(
            first.checkpoint, collector_version=version, stream_position=43
        ),
    )

    with pytest.raises(CoverageVersionConflictException):
        coverage.observe(invalid)

    with pytest.raises(CoverageVersionConflictException):
        GuildHistoryCoverageAggregate.rehydrate([first, invalid])

    assert coverage.checkpoint == first.checkpoint
    assert coverage.pull_events() == [first]
