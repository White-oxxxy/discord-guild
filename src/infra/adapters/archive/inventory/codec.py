import json
from decimal import Decimal, InvalidOperation
from typing import Literal

import msgspec

from src.infra.adapters.archive.exception import ArchiveException

type InventoryPart = Literal["heads", "blocks"]


def decode_document[T](
    document: bytes | bytearray,
    model: type[T],
    invalid: type[ArchiveException],
) -> T:
    def unique_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
        fields = dict(pairs)

        if len(fields) != len(pairs):
            raise invalid()

        return fields

    try:
        data = json.loads(
            document.decode("utf-8"),
            parse_float=Decimal,
            object_pairs_hook=unique_fields,
        )

        return msgspec.convert(data, model)

    except (ValueError, InvalidOperation, RecursionError, msgspec.ValidationError):
        raise invalid() from None


def encode_record(record: object) -> bytes:
    data = json.dumps(
        record,
        default=str,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )

    return data.encode() + b"\n"
