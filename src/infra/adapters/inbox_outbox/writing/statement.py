from functools import lru_cache

from sqlalchemy import bindparam, text
from sqlalchemy.sql.elements import TextClause

from src.infra.adapters.inbox_outbox.message import OutboxMessage
from src.infra.db.models.outbox import OutboxMessageModel

FIELDS = (
    "id",
    "event_id",
    "event_type",
    "event_version",
    "source_context",
    "aggregate_id",
    "aggregate_type",
    "aggregate_version",
    "payload",
    "event_created_at",
    "status",
)
MAX_ROWS = (32_767 - 2) // len(FIELDS)


@lru_cache(maxsize=8)
def batch_statement(count: int) -> TextClause:
    columns = OutboxMessageModel.metadata.tables["outbox"].c
    bindings = []
    records = []

    for index in range(count):
        params = []

        for name in FIELDS:
            param = f"{name}_{index}"
            bindings.append(bindparam(param, type_=columns[name].type))
            params.append(f":{param}")

        records.append(f"({index}, {', '.join(params)})")

    names = ", ".join(FIELDS)

    return text(f"""
        WITH allocated AS (
            INSERT INTO outbox_counters (ordering_key, last_position)
            VALUES (:key, :count)
            ON CONFLICT (ordering_key) DO UPDATE
            SET last_position = outbox_counters.last_position + excluded.last_position
            RETURNING last_position
        )
        INSERT INTO outbox ({names}, ordering_key, ordering_position)
        SELECT {names}, :key, allocated.last_position - :count + ordinal + 1
        FROM (VALUES {", ".join(records)}) AS batch (ordinal, {names})
        CROSS JOIN allocated
    """).bindparams(*bindings)


def batch_parameters(key: str, messages: list[OutboxMessage]) -> dict[str, object]:
    parameters: dict[str, object] = {"key": key, "count": len(messages)}

    for index, message in enumerate(messages):
        for name in FIELDS:
            attribute = "created_at" if name == "event_created_at" else name
            parameters[f"{name}_{index}"] = getattr(message, attribute)

    return parameters
