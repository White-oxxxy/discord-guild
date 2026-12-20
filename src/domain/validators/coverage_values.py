from typing import TYPE_CHECKING

from src.domain.validators.discord_id import is_snowflake
from src.domain.validators.values import require_position, require_utc, require_uuid
from src.domain.values.coverage.exception import (
    IncompleteRestorationException,
    InvalidCoverageKeyException,
    InvalidCoverageWindowException,
    InvalidGapDetailsException,
    InvalidGapIntervalException,
    InvalidGapResumptionException,
    InvalidRemainingIntervalsException,
    MissingOpenIntervalException,
)
from src.domain.values.guild import GuildDiscordIdValue

if TYPE_CHECKING:
    from src.domain.values.coverage.base import (
        CoverageKey,
        GapInterval,
        HistoryCheckpoint,
        HistoryGap,
    )


class CoverageValueValidator:
    @staticmethod
    def validate_key(key: CoverageKey) -> None:
        from src.domain.values.coverage.base import HistoryFamily

        if not isinstance(key.guild_id, GuildDiscordIdValue) or not isinstance(
            key.family,
            HistoryFamily,
        ):
            raise InvalidCoverageKeyException()

        if not is_snowflake(key.guild_id.value):
            raise InvalidCoverageKeyException()

    @staticmethod
    def validate_checkpoint(checkpoint: HistoryCheckpoint) -> None:
        require_utc(checkpoint.tracking_started_at)
        require_utc(checkpoint.checked_through_at)
        require_position(checkpoint.stream_position, minimum=0)

        if checkpoint.collector_version is not None:
            require_position(checkpoint.collector_version)

        if checkpoint.checked_through_at < checkpoint.tracking_started_at:
            raise InvalidCoverageWindowException()

    @staticmethod
    def validate_interval(interval: GapInterval) -> None:
        require_utc(interval.start_at)

        if interval.end_at is not None:
            require_utc(interval.end_at)

            if interval.end_at <= interval.start_at:
                raise InvalidGapIntervalException()

    @staticmethod
    def validate_gap(gap: HistoryGap) -> None:
        from src.domain.values.coverage.base import GapStatus

        require_uuid(gap.gap_id)
        require_utc(gap.opened_at)

        if (
            not isinstance(gap.reason, str)
            or not gap.reason.strip()
            or not isinstance(gap.status, GapStatus)
        ):
            raise InvalidGapDetailsException()

        if gap.resumed_at is not None:
            require_utc(gap.resumed_at)

            if gap.resumed_at < gap.opened_at:
                raise InvalidGapResumptionException()

        if not isinstance(gap.remaining, tuple):
            raise InvalidRemainingIntervalsException()

        if gap.status is GapStatus.RESTORED:
            if gap.resumed_at is None or gap.remaining:
                raise IncompleteRestorationException()

            return

        CoverageValueValidator._validate_remaining(gap)

    @staticmethod
    def _validate_remaining(gap: HistoryGap) -> None:
        from src.domain.values.coverage.base import GapInterval

        if not gap.remaining:
            raise InvalidRemainingIntervalsException()

        previous_end = gap.opened_at

        for interval in gap.remaining:
            if (
                not isinstance(interval, GapInterval)
                or previous_end is None
                or interval.start_at < previous_end
            ):
                raise InvalidRemainingIntervalsException()

            if gap.resumed_at is not None and (
                interval.end_at is None or interval.end_at > gap.resumed_at
            ):
                raise InvalidRemainingIntervalsException()

            previous_end = interval.end_at

        if gap.resumed_at is None and previous_end is not None:
            raise MissingOpenIntervalException()
