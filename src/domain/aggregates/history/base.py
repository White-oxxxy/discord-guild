from dataclasses import dataclass
from typing import ClassVar

from src.domain.aggregates.base import Aggregate
from src.domain.aggregates.exception import (
    DifferentAggregatesEventsInStreamException,
    InvalidEventException,
)
from src.domain.event.history import HistoryDomainEvent
from src.domain.uuid7 import uuid7_native
from src.domain.validators.values import require_utc, require_uuid
from src.domain.values.entity import EntityIdValue


@dataclass(
    slots=True,
    kw_only=True,
)
class HistoryAggregate(Aggregate):
    stream_name: ClassVar[str]

    @staticmethod
    def new_stream_id() -> EntityIdValue:
        return EntityIdValue(uuid7_native())

    def _check_stream(self, event: HistoryDomainEvent) -> None:
        if not isinstance(event.aggregate_id, EntityIdValue):
            raise InvalidEventException()

        if event.aggregate_id != self.id:
            raise DifferentAggregatesEventsInStreamException()

        require_uuid(event.id)
        require_utc(event.created_at)
