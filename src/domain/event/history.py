from dataclasses import dataclass, field
from typing import ClassVar

from src.domain.event.base import DomainEvent
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.event import DomainEventType


@dataclass(
    kw_only=True,
    slots=True,
)
class HistoryDomainEvent(DomainEvent):
    event_name: ClassVar[str]

    aggregate_version: AggregateVersion = field(
        default_factory=AggregateVersion.initial
    )

    def __post_init__(self) -> None:
        self.type = DomainEventType(self.event_name)
        self.version = 1
