import logging
from datetime import UTC, datetime
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from structlog.contextvars import get_contextvars

from src.application.event.member import DiscordProfileSnapshot
from src.domain.values.profile.base import DiscordProfile
from src.infra.adapters.event_bus import EventBusAdapter
from src.infra.adapters.inbox_outbox.exception.outbox import (
    OutboxMessageAlreadyExistException,
)
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.context import LogContext
from src.infra.adapters.message_broker.integration_events.discord_profile import (
    DiscordProfileSnapshotIntegrationEvent,
)


@pytest.mark.parametrize("failed", [False, True])
async def test_publish_logs_outbox_result(
    failed: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    event = DiscordProfileSnapshot(
        aggregate_id=uuid4(),
        aggregate_version=1,
        user_id="22",
        valid_from=datetime.now(UTC),
        profile=DiscordProfile(username="private"),
    )
    outbox = AsyncMock(spec=Outbox)
    bus = EventBusAdapter(outbox)
    error = OutboxMessageAlreadyExistException(event_id=uuid4())

    async def add(event: DiscordProfileSnapshotIntegrationEvent) -> None:
        context = get_contextvars()
        assert context["operation"] == "event_bus.publish"
        assert context["event_id"] == event.event_id
        assert context["aggregate_id"] == event.aggregate_id

        if failed:
            raise error

    outbox.add.side_effect = add

    with (
        LogContext(operation="outer"),
        caplog.at_level(logging.DEBUG, logger=EventBusAdapter.__module__),
    ):
        if failed:
            with pytest.raises(OutboxMessageAlreadyExistException) as raised:
                await bus.publish(event)

            assert raised.value is error
        else:
            await bus.publish(event)

        assert get_contextvars() == {"operation": "outer"}

    outbox.add.assert_awaited_once()
    (record,) = caplog.records
    assert record.name == EventBusAdapter.__module__
    assert record.__dict__["log_type"] == LogType.DEV
    assert (
        record.__dict__["event_name"] == DiscordProfileSnapshotIntegrationEvent.__name__
    )

    if failed:
        assert record.levelno == logging.ERROR
        assert record.__dict__["error_type"] == type(error).__name__
        assert record.exc_info is not None
        assert record.exc_info[1] is error
    else:
        assert record.levelno == logging.DEBUG
        assert record.exc_info is None
