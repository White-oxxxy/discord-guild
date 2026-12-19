from dataclasses import dataclass
from typing import Self

from src.domain.validators.values import validate_version
from src.domain.values.base import SimpleValueObject


@dataclass(
    frozen=True,
    slots=True,
    order=True,
)
class AggregateVersion(SimpleValueObject[int]):
    _value: int

    def __post_init__(self) -> None:
        validate_version(self.value)

    def bump(self) -> Self:
        return type(self)(self.value + 1)

    @classmethod
    def initial(cls) -> Self:
        return cls(0)
