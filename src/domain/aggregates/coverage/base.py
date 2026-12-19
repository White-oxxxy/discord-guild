from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import override
from uuid import UUID

from src.domain.aggregates.coverage.exception import InvalidCoverageEventException
from src.domain.aggregates.history.base import HistoryAggregate
from src.domain.event.base import DomainEvent
from src.domain.event.coverage import GuildHistoryCoverageChangedDomainEvent
from src.domain.policies.coverage import HistoryCoveragePolicy
from src.domain.validators.coverage import HistoryCoverageValidator
from src.domain.values.coverage.base import CoverageKey, HistoryCheckpoint, HistoryGap


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildHistoryCoverageAggregate(HistoryAggregate):
    stream_name = "guild-history-coverage"

    key: CoverageKey | None = field(default=None, init=False)
    checkpoint: HistoryCheckpoint | None = field(default=None, init=False)
    _gaps: dict[UUID, HistoryGap] = field(default_factory=dict, init=False)

    @property
    def gaps(self) -> Mapping[UUID, HistoryGap]:
        return MappingProxyType(self._gaps)

    def observe(
        self,
        event: GuildHistoryCoverageChangedDomainEvent,
    ) -> None:
        self._check_stream(event)
        HistoryCoverageValidator.validate_event(self.key, event)

        if HistoryCoveragePolicy.accepts(self, event):
            self._apply(event)

    @override
    def _when(
        self,
        event: DomainEvent,
    ) -> None:
        if not isinstance(event, GuildHistoryCoverageChangedDomainEvent):
            raise InvalidCoverageEventException()

        self._check_stream(event)
        HistoryCoverageValidator.validate_event(self.key, event)
        HistoryCoverageValidator.validate_checkpoint(
            self.checkpoint,
            event.checkpoint,
        )

        gap = event.gap
        if gap is not None:
            previous = self._gaps.get(gap.gap_id)

            if gap != previous:
                HistoryCoverageValidator.validate_gap(previous, gap)
                self._gaps[gap.gap_id] = gap

        self.key = event.key
        self.checkpoint = event.checkpoint
