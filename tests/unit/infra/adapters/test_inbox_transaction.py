from contextlib import nullcontext
from unittest.mock import AsyncMock, Mock

import pytest

from src.application.ports.transactional_manager import TransactionalManager
from src.infra.adapters.inbox_outbox.candidates.buffer import InboxCandidateBuffer
from src.infra.adapters.inbox_outbox.candidates.selector import InboxCandidateSelector
from src.infra.adapters.inbox_outbox.exception.outbox import (
    OutboxPayloadTooLargeException,
)
from src.infra.adapters.inbox_outbox.message import DeferralOutcome, InboxSubscription
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxPageReader
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from tests.ioc.database import inbox_settings


@pytest.mark.parametrize("outcome", [DeferralOutcome.SAVED, DeferralOutcome.SKIPPED])
async def test_deferral_receives_original_exception_code(
    member_observed: GuildMemberObservedIntegrationEvent,
    outcome: DeferralOutcome,
) -> None:
    manager = Mock(spec=TransactionalManager)
    manager.transaction.return_value = nullcontext()
    inbox = AsyncMock(spec=Inbox)
    inbox.try_first.return_value = member_observed
    inbox.has_selection = True
    inbox.defer_selected.return_value = outcome

    error = OutboxPayloadTooLargeException(event_id=member_observed.event_id, limit=1)
    processor = InboxProcessor(
        inbox,
        manager,
        AsyncMock(side_effect=error),
        AsyncMock(spec=InboxPageReader),
        selector=InboxCandidateSelector(
            buffer=InboxCandidateBuffer(settings=inbox_settings()),
            subscription=InboxSubscription.COMMAND,
        ),
        subscription=InboxSubscription.COMMAND,
    )

    assert await processor.process_with_recovery(delay_ms=2000) is outcome
    inbox.defer_selected.assert_awaited_once_with(
        delay_ms=2000, error_code=type(error).__name__, count_failure=True
    )
    inbox.mark_as_processed.assert_not_awaited()
    inbox.mark_as_failed.assert_not_awaited()
