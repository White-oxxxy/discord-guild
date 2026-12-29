import json
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.config.settings import (
    OutboxSettings,
    OutboxWriteSettings,
)
from src.infra.adapters.inbox_outbox.exception.outbox import (
    OutboxPayloadTooLargeException,
)
from src.infra.adapters.inbox_outbox.mappers import OutboxEventMapper
from src.infra.adapters.inbox_outbox.writing.writer import OutboxBatchWriter
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMemberSnapshotIntegrationEvent,
)
from src.infra.adapters.message_broker.routing import KafkaEventRouter
from src.infra.config_loader import load_config
from src.infra.exception import ConfigError


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("max_rows", "0"),
        ("max_rows", "2979"),
        ("max_rows", "true"),
        ("max_payload_bytes", "-1"),
        ("enabled", "1"),
    ],
)
def test_invalid_write_limits(config_path: Path, field: str, value: str) -> None:
    options = {"enabled": "true", "max_rows": "128", "max_payload_bytes": "1048576"}
    options[field] = value
    config_path.write_text(
        "[outbox.write]\n"
        + "\n".join(f"{key} = {item}" for key, item in options.items())
    )

    with pytest.raises(ConfigError):
        load_config(OutboxSettings, "outbox", config_path)


async def test_batch_boundaries_and_preflight(
    outgoing: OutboxEventMapper,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
) -> None:
    size = len(json.dumps(outgoing.to_message(member_snapshot).payload).encode())
    writer = OutboxBatchWriter(
        _settings=OutboxWriteSettings(
            enabled=True, max_rows=128, max_payload_bytes=size
        ),
        _router=KafkaEventRouter(),
        _events=outgoing,
    )
    session = AsyncMock(spec=AsyncSession)
    oversized = replace(member_snapshot, event_id=uuid4(), nickname="Alice!")

    await writer.write(session, ())

    with pytest.raises(OutboxPayloadTooLargeException) as error:
        await writer.write(session, (member_snapshot, oversized))

    assert error.value.event_id == oversized.event_id
    session.flush.assert_not_awaited()
    session.execute.assert_not_awaited()

    second = replace(member_snapshot, event_id=uuid4())
    await writer.write(session, (member_snapshot, second))

    assert session.execute.await_count == 2
    assert [call.args[1]["event_id_0"] for call in session.execute.await_args_list] == [
        member_snapshot.event_id,
        second.event_id,
    ]


def test_load_write_settings(config_path: Path) -> None:
    config_path.write_text("""
[outbox.write]
enabled = false
max_rows = 128
max_payload_bytes = 1048576
""")

    settings = load_config(OutboxSettings, "outbox", config_path)

    assert settings.write == OutboxWriteSettings(
        enabled=False,
        max_rows=128,
        max_payload_bytes=1048576,
    )


async def test_batch_statement_count_and_key_order(
    outgoing: OutboxEventMapper,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
) -> None:
    writer = OutboxBatchWriter(
        _settings=OutboxWriteSettings(
            enabled=True, max_rows=128, max_payload_bytes=1048576
        ),
        _router=KafkaEventRouter(),
        _events=outgoing,
    )
    session = AsyncMock(spec=AsyncSession)
    other = replace(member_snapshot, event_id=uuid4(), guild_id="12")
    members = tuple(replace(member_snapshot, event_id=uuid4()) for _ in range(129))

    await writer.write(session, (other, *members))

    calls = session.execute.await_args_list
    assert [call.args[1]["count"] for call in calls] == [128, 1, 1]
    assert [json.loads(call.args[1]["key"])[1] for call in calls] == ["11", "11", "12"]
    assert len(calls[0].args[0].compile().params) == 1410
