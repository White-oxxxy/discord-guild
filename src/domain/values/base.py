from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.domain.values.exception import EmptyValueException, InvalidValueTypeException


@dataclass(
    frozen=True,
    slots=True,
)
class BaseValueObject(ABC):
    @abstractmethod
    def __post_init__(self) -> None: ...


@dataclass(
    frozen=True,
    slots=True,
)
class CompositeValueObject(BaseValueObject):
    pass


@dataclass(
    frozen=True,
    slots=True,
)
class SimpleValueObject[ValueType](BaseValueObject):
    _value: ValueType

    def __post_init__(self) -> None:
        if self._value is None:
            raise EmptyValueException()

    @property
    def value(self) -> ValueType:
        return self._value


@dataclass(
    frozen=True,
    slots=True,
)
class StringValue(SimpleValueObject[str]):
    def __post_init__(self) -> None:
        super().__post_init__()
        if not isinstance(self.value, str):
            raise InvalidValueTypeException()
