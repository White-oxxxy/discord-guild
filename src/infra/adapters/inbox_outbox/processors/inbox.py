import logging
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
)
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass, field

from src.application.ports.transactional_manager import TransactionalManager
from src.infra.adapters.inbox_outbox.candidate import (
    CandidatePosition,
    InboxCandidate,
    InboxCandidatePage,
)
from src.infra.adapters.inbox_outbox.candidate_selector import InboxCandidateSelector
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
    InvalidInboxCandidateBatchException,
)
from src.infra.adapters.inbox_outbox.message import (
    DeferralOutcome,
    InboxSubscription,
    MessageStatus,
)
from src.infra.adapters.inbox_outbox.ports.candidate_reader import (
    InboxCandidateReader,
)
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.events import event_log_context
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.availability import DatabaseFailure, DatabaseFailureClassifier

logger = logging.getLogger(__name__)


@dataclass
class InboxProcessor:
    _inbox: Inbox
    _transactional_manager: TransactionalManager
    _handle: Callable[[BaseIntegrationEvent], Awaitable[None]]
    _reader: InboxCandidateReader
    selector: InboxCandidateSelector = field(kw_only=True)
    subscription: InboxSubscription = field(kw_only=True)
    _retry: TransactionRetry = field(default_factory=TransactionRetry, kw_only=True)

    async def process_next(self) -> MessageStatus | None:
        if self.subscription != self.selector.subscription:
            raise InvalidInboxCandidateBatchException()

        async with self.selector.gate:
            return await self._retry.run(self._process_next)

    async def process_with_recovery(
        self, *, delay_ms: int
    ) -> MessageStatus | DeferralOutcome | None:
        metrics = self.selector.metrics
        timer = metrics.processing.time() if metrics is not None else nullcontext()

        try:
            with timer:
                return await self.process_next()

        except Exception as error:
            failure = DatabaseFailureClassifier.classify(error)

            if failure not in (DatabaseFailure.UNKNOWN, DatabaseFailure.QUERY_TIMEOUT):
                raise

            if not self._inbox.has_selection:
                raise

            timeout = failure == DatabaseFailure.QUERY_TIMEOUT
            delay = (
                self.selector.buffer.settings.query_timeout_delay_ms
                if timeout
                else delay_ms
            )
            code = failure.value if timeout else type(error).__name__

            outcome = await self._defer(delay_ms=delay, code=code, timeout=timeout)

            if outcome is DeferralOutcome.STALE:
                async with self.selector.gate:
                    self.selector.reset()

            logger.exception(
                "Inbox processing failed, deferral outcome: %s",
                outcome,
                extra={
                    "log_type": LogType.DEV,
                    "subscription": self.subscription.value,
                },
            )

            return outcome

    async def _defer(
        self, *, delay_ms: int, code: str, timeout: bool
    ) -> DeferralOutcome:
        async def save() -> DeferralOutcome:
            async with self._transactional_manager.transaction():
                return await self._inbox.defer_selected(
                    delay_ms=delay_ms, error_code=code, count_failure=not timeout
                )

        metrics = self.selector.metrics
        reason = "query_timeout" if timeout else "processing_error"

        timer = metrics.deferral.time() if metrics is not None else nullcontext()

        try:
            with timer:
                outcome = await self._retry.run(save)
        except Exception:
            if metrics is not None:
                metrics.deferrals[reason, "error"].inc()

                if timeout:
                    metrics.timeout_unsaved.inc()

            raise

        if metrics is not None:
            metrics.deferrals[reason, outcome].inc()

            if timeout:
                counter = (
                    metrics.timeout_saved
                    if outcome is DeferralOutcome.SAVED
                    else metrics.timeout_unsaved
                )
                counter.inc()

        return outcome

    @asynccontextmanager
    async def _transaction(
        self, *, position: CandidatePosition | None = None, direct: bool = False
    ) -> AsyncIterator[None]:
        self._inbox.reset_selection()

        try:
            async with self._transactional_manager.transaction():
                yield

        except BaseException as error:
            failure = (
                DatabaseFailureClassifier.classify(error)
                if isinstance(error, Exception)
                else None
            )
            selector = self.selector

            if failure == DatabaseFailure.QUERY_TIMEOUT or (
                failure == DatabaseFailure.UNKNOWN and self._inbox.has_selection
            ):
                if position is not None:
                    selector.finish(position, processed=False)
                elif direct:
                    selector.blocked = self._inbox.first_candidate
            else:
                selector.reset()

            if (
                failure == DatabaseFailure.SERIALIZATION_CONFLICT
                and selector.metrics is not None
            ):
                selector.metrics.conflicts.inc()

            raise

    async def _process_next(self) -> MessageStatus | None:
        selector = self.selector
        pages = 0
        searched_from_start = False

        while True:
            while (head := selector.first()) is not None:
                position, key = head

                async with self._transaction(position=position):
                    event = await self._inbox.claim(key)
                    status = (
                        await self._process_event(event) if event is not None else None
                    )

                selector.finish(position, processed=status == MessageStatus.PROCESSED)

                if selector.metrics is not None:
                    if status is None:
                        selector.metrics.misses.inc()
                    else:
                        selector.metrics.hits.inc()

                if status is not None:
                    return status

            if pages == selector.max_batches or (
                searched_from_start and selector.cursor is None
            ):
                return None

            if selector.cursor is None:
                searched_from_start = True

            result = await self._search()

            if result is None:
                selector.processed = 0
                return None

            if isinstance(result, MessageStatus):
                selector.processed += 1
                return result

            selector.load(result)
            pages += 1

    async def _search(self) -> InboxCandidatePage | MessageStatus | None:
        selector = self.selector
        direct = (
            selector.blocked is None
            and selector.cursor is None
            and selector.can_try_first
        )
        blocked = selector.blocked

        if direct:
            async with self._transaction(direct=True):
                first = await self._inbox.try_first(subscription=self.subscription)

                if first is None:
                    return None

                if not isinstance(first, InboxCandidate):
                    return await self._process_event(first)

            blocked = first
            selector.blocked = blocked

        async with self._transaction():
            page = await selector.read(self._reader, blocked)

        selector.blocked = None

        return page

    async def _process_event(self, event: BaseIntegrationEvent) -> MessageStatus:
        with event_log_context(event, subscription=self.subscription.value):
            try:
                async with self._transactional_manager.transaction(nested=True):
                    await self._handle(event)

            except InboxMessageRejectedException as err:
                if err.event_id != event.event_id:
                    raise

                logger.warning(
                    msg="Inbox processor: event rejected by handler",
                    extra={
                        "event_id": event.event_id,
                        "event_name": event.event_type,
                        "log_type": LogType.DEV,
                    },
                )

                await self._inbox.mark_as_failed(
                    event_id=event.event_id,
                    retry_key=err.retry_key,
                    subscription=self.subscription,
                )

                return MessageStatus.FAILED

            await self._inbox.mark_as_processed(
                event_id=event.event_id,
                subscription=self.subscription,
            )

        return MessageStatus.PROCESSED


@dataclass
class EvidenceInboxProcessor(InboxProcessor):
    subscription: InboxSubscription = field(
        default=InboxSubscription.EVIDENCE, init=False
    )
