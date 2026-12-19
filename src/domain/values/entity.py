from dataclasses import dataclass
from uuid import UUID

from src.domain.values.base import SimpleValueObject
from src.domain.values.exception import InvalidValueTypeException


@dataclass(
    frozen=True,
    slots=True,
)
class EntityIdValue(SimpleValueObject[UUID]):
    _value: UUID

    def __post_init__(self) -> None:
        super().__post_init__()
        if not isinstance(self.value, UUID):
            raise InvalidValueTypeException()
