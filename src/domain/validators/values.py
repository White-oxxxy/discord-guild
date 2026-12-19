from datetime import datetime, timedelta
from uuid import UUID

from src.domain.types import Number
from src.domain.values.exception import (
    InvalidNumberTypeException,
    InvalidPositionException,
    InvalidTimestampException,
    InvalidUuidException,
    NotPositiveNumberException,
    NumberIsntIntegerException,
)


def validate_version(value: object) -> None:
    if not isinstance(value, Number):
        raise InvalidNumberTypeException()

    if type(value) is not int:
        raise NumberIsntIntegerException(current_number=value)

    if value < 0:
        raise NotPositiveNumberException(value=value)


def non_blank(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def require_uuid(value: object) -> None:
    if not isinstance(value, UUID) or not value.int:
        raise InvalidUuidException()


def require_utc(value: object) -> None:
    if not isinstance(value, datetime) or value.utcoffset() != timedelta(0):
        raise InvalidTimestampException()


def require_position(
    value: object,
    *,
    minimum: int = 1,
) -> None:
    if type(value) is not int or value < minimum:
        raise InvalidPositionException()
