import pytest

from tests.factories.outbox_order import (
    MAX_PARAMETERS,
    MAX_ROWS,
    OutboxPayloadTooLarge,
    WriteMode,
    batch_statement,
)


def test_parameter_guard_rejects_oversized_statement() -> None:
    fields = (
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
    statement = batch_statement(fields, MAX_ROWS, WriteMode.COMBINED)
    assert len(statement.compile().params) == 1410

    with pytest.raises(OutboxPayloadTooLarge):
        batch_statement(
            fields, (MAX_PARAMETERS - 2) // len(fields) + 1, WriteMode.COMBINED
        )
