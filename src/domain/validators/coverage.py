from collections.abc import Mapping
from uuid import UUID

from src.domain.aggregates.coverage.exception import (
    CoverageStreamMismatchException,
    CoverageVersionConflictException,
    HistoryGapNotFoundException,
    InvalidCheckpointException,
    InvalidCoverageEventException,
    InvalidGapTransitionException,
)
from src.domain.event.coverage import GuildHistoryCoverageChangedDomainEvent
from src.domain.values.coverage.base import (
    CoverageKey,
    GapInterval,
    GapStatus,
    HistoryCheckpoint,
    HistoryGap,
)


def require_gap(
    gaps: Mapping[UUID, HistoryGap],
    gap_id: UUID,
) -> HistoryGap:
    try:
        return gaps[gap_id]
    except KeyError as error:
        raise HistoryGapNotFoundException() from error


class HistoryCoverageValidator:
    @staticmethod
    def validate_event(
        key: CoverageKey | None,
        event: GuildHistoryCoverageChangedDomainEvent,
    ) -> None:
        if not isinstance(event.key, CoverageKey) or (
            key is not None and event.key != key
        ):
            raise CoverageStreamMismatchException()

        if not isinstance(event.checkpoint, HistoryCheckpoint) or (
            event.gap is not None and not isinstance(event.gap, HistoryGap)
        ):
            raise InvalidCoverageEventException()

    @staticmethod
    def validate_checkpoint(
        previous: HistoryCheckpoint | None,
        incoming: HistoryCheckpoint,
    ) -> None:
        version = previous.collector_version if previous is not None else None

        if (
            version is not None or incoming.collector_version is not None
        ) and incoming.collector_version != (version or 0) + 1:
            raise CoverageVersionConflictException()

        if previous is not None and (
            incoming.tracking_started_at != previous.tracking_started_at
            or incoming.checked_through_at < previous.checked_through_at
            or incoming.stream_position < previous.stream_position
        ):
            raise InvalidCheckpointException()

    @staticmethod
    def validate_gap(
        previous: HistoryGap | None,
        incoming: HistoryGap,
    ) -> None:
        if previous is None:
            if (
                incoming.status is not GapStatus.OPEN
                or incoming.resumed_at is not None
                or incoming.remaining != (GapInterval(start_at=incoming.opened_at),)
            ):
                raise InvalidGapTransitionException()

            return

        if (
            previous.status is GapStatus.RESTORED
            or incoming.status is GapStatus.OPEN
            or incoming.reason != previous.reason
            or incoming.opened_at != previous.opened_at
            or (
                previous.resumed_at is not None
                and incoming.resumed_at != previous.resumed_at
            )
        ):
            raise InvalidGapTransitionException()

        for interval in incoming.remaining:
            if not any(old.contains(interval) for old in previous.remaining):
                raise InvalidGapTransitionException()
