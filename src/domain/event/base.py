from abc import ABC
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TypeVar
from uuid import UUID

from src.domain.uuid7 import uuid7_native
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.entity import EntityIdValue
from src.domain.values.event import DomainEventType


@dataclass(
    slots=True,
    kw_only=True,
)
class DomainEvent(ABC):
    id: UUID = field(default_factory=uuid7_native, init=False)
    type: DomainEventType = field(init=False)
    version: int = field(init=False)
    aggregate_id: EntityIdValue
    aggregate_version: AggregateVersion
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC), init=False)


TDomainEvent = TypeVar("TDomainEvent", bound=DomainEvent)
