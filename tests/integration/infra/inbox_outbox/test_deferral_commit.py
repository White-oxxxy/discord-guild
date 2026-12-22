from dataclasses import replace
from unittest.mock import patch

import pytest
from asyncpg import Connection, StatementCompletionUnknownError
from dishka import AsyncContainer
from prometheus_client import CollectorRegistry
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.circuit_breaker.state import CircuitState
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.inbox_outbox.processors.resilient import ResilientInboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.metrics.inbox import create_inbox_metrics
from src.infra.db.availability import DatabaseFailure, DatabaseFailureClassifier
from src.infra.db.models.inbox import InboxDeliveryModel


@pytest.mark.parametrize("committed", [False, True])
@pytest.mark.parametrize("timeout_error", [False, True])
async def test_unknown_deferral_commit_is_not_retried(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    committed: bool,
    timeout_error: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    handler = await queue_request.get(ResilientInboxProcessor[InboxProcessor])
    subscription = InboxSubscription.COMMAND
    registry = CollectorRegistry()
    metrics = create_inbox_metrics(registry)
    handler._processor.selector.buffer.metrics = metrics[subscription]

    async with session.begin():
        await inbox.add(member_observed, subscription=subscription)

    attempts = 0
    commits = 0
    execute = Connection.execute

    async def fail(event: BaseIntegrationEvent) -> None:
        nonlocal attempts
        attempts += 1
        assert event == member_observed

        if timeout_error:
            raise TimeoutError

        raise RuntimeError

    async def interrupt(
        connection: Connection, query: str, *args: object, timeout: float | None = None
    ) -> str:
        nonlocal commits

        if query != "COMMIT;":
            return await execute(connection, query, *args, timeout=timeout)

        commits += 1
        await execute(
            connection, query if committed else "ROLLBACK;", *args, timeout=timeout
        )
        message = "statement completion unknown"
        raise StatementCompletionUnknownError(message)

    worker = replace(handler, _processor=replace(handler._processor, _handle=fail))

    with (
        patch.object(Connection, "execute", interrupt),
        pytest.raises(DBAPIError) as raised,
    ):
        await worker.process_next(delay_ms=2000)

    assert (
        DatabaseFailureClassifier.classify(raised.value)
        is DatabaseFailure.AMBIGUOUS_RESULT
    )
    assert attempts == commits == 1
    assert worker._breaker.state is CircuitState.CLOSED

    row = InboxDeliveryModel
    async with migration_engine.connect() as other:
        delivery = (
            await other.execute(
                select(
                    row.status,
                    row.failure_count,
                    row.next_attempt_at,
                    row.last_error_code,
                ).where(
                    row.event_id == member_observed.event_id,
                    row.subscription == subscription,
                )
            )
        ).one()

    assert delivery.status == MessageStatus.PENDING
    assert delivery.failure_count == int(committed and not timeout_error)
    assert (delivery.next_attempt_at is not None) is committed
    code = "query_timeout" if timeout_error else "RuntimeError"
    assert delivery.last_error_code == (code if committed else None)

    labels = {"subscription": subscription.value}

    for operation in ("processing", "deferral"):
        assert (
            registry.get_sample_value(
                f"discord_guild_inbox_{operation}_seconds_count", labels
            )
            == 1
        )

    assert (
        registry.get_sample_value(
            "discord_guild_inbox_polls_total", {**labels, "outcome": "error"}
        )
        == 1
    )

    reason = "query_timeout" if timeout_error else "processing_error"

    for outcome in ("saved", "skipped", "stale", "error"):
        assert registry.get_sample_value(
            "discord_guild_inbox_deferrals_total",
            {**labels, "reason": reason, "outcome": outcome},
        ) == int(outcome == "error")
