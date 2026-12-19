from src.domain.validators.values import non_blank
from src.domain.values.exception import EmptyValueException, InvalidValueTypeException


class DiscordIdValidator:
    @staticmethod
    def validate(value: object) -> None:
        if value is not None and not isinstance(value, str):
            raise InvalidValueTypeException()

        if not non_blank(value):
            raise EmptyValueException()

    @staticmethod
    def is_positive_decimal(value: object) -> bool:
        return (
            isinstance(value, str)
            and value.isascii()
            and value.isdecimal()
            and not value.startswith("0")
        )


def is_snowflake(value: str) -> bool:
    return (
        len(value) <= 20
        and DiscordIdValidator.is_positive_decimal(value)
        and int(value) < 2**64
    )
