from dataclasses import dataclass

from src.domain.values.base import StringValue


@dataclass(
    frozen=True,
    slots=True,
)
class DomainEventType(StringValue):
    pass
