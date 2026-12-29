import logging
from collections.abc import (
    Awaitable,
    Callable,
)
from contextlib import nullcontext
from dataclasses import dataclass, field
from math import ceil
from time import monotonic

from src.application.ports.transactional_manager import TransactionalManager
from src.infra.adapters.inbox_outbox.candidates.models import (
    CandidatePosition,
    InboxCandidate,
    InboxCandidatePage,
)
from src.infra.adapters.inbox_outbox.candidates.selector import InboxCandidateSelector
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxClaimTimeoutException,
    InboxMessageRejectedException,
    InvalidInboxCandidateBatchException,
)
from src.infra.adapters.inbox_outbox.message import (
    DeferralOutcome,
    InboxScanOutcome,
    InboxSubscription,
    MessageStatus,
)
from src.infra.adapters.inbox_outbox.ports.candidate_reader import (
    InboxPageReader,
)
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.barriers import BarrierSignal
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.events import event_log_context
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.availability import DatabaseFailure, DatabaseFailureClassifier

logger = logging.getLogger(__name__)


type InboxPollResult = MessageStatus | InboxScanOutcome | None


@dataclass(
    slots=True,
    kw_only=True,
)
class CandidateScan:
    deadline: float
    pages: int = 0


@dataclass
class InboxProcessor:
    _inbox: Inbox
    _transactional_manager: TransactionalManager
    _handle: Callable[[BaseIntegrationEvent], Awaitable[None]]
    _reader: InboxPageReader
    selector: InboxCandidateSelector = field(kw_only=True)
    subscription: InboxSubscription = field(kw_only=True)
    _retry: TransactionRetry = field(default_factory=TransactionRetry, kw_only=True)
    _barrier_signal: BarrierSignal | None = field(default=None, kw_only=True)

    async def process_next(self) -> InboxPollResult:
        if self.subscription != self.selector.subscription:
            raise InvalidInboxCandidateBatchException()

        async with self.selector.gate:
            settings = self.selector.buffer.settings
            scan = CandidateScan(
                deadline=monotonic() + settings.candidate_scan_budget_ms / 1000
            )

            result = await self._retry.run(lambda: self._process_next(scan))

            if (
                result is MessageStatus.PROCESSED
                and self._inbox.under_barrier
                and self._barrier_signal is not None
            ):
                self._barrier_signal.set()

            return result

    async def process_with_recovery(
        self, *, delay_ms: int
    ) -> InboxPollResult | DeferralOutcome:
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

    def _transaction_failed(
        self, error: BaseException, *, position: CandidatePosition | None = None
    ) -> None:
        failure = (
            DatabaseFailureClassifier.classify(error)
            if isinstance(error, Exception)
            else None
        )

        if failure == DatabaseFailure.QUERY_TIMEOUT or (
            failure == DatabaseFailure.UNKNOWN and self._inbox.has_selection
        ):
            if position is None:
                self.selector.blocked = self._inbox.first_candidate
            else:
                self.selector.finish(position, processed=False)

            return

        self._reset_after_failure(failure)

    def _reset_after_failure(self, failure: DatabaseFailure | None) -> None:
        self.selector.reset()

        metrics = self.selector.metrics
        if failure == DatabaseFailure.SERIALIZATION_CONFLICT and metrics is not None:
            metrics.conflicts.inc()

    async def _process_next(self, scan: CandidateScan) -> InboxPollResult:
        selector = self.selector
        settings = selector.buffer.settings
        searched_from_start = False
        timed_out = False

        while True:
            remaining = ceil((scan.deadline - monotonic()) * 1000)
            if remaining <= 0:
                return InboxScanOutcome.BUDGET_EXHAUSTED

            if (head := selector.first()) is not None:
                position, key = head
                timeout_ms = min(remaining, settings.candidate_statement_timeout_ms)

                status = await self._claim(position, key, timeout_ms)
                if isinstance(status, InboxScanOutcome):
                    timed_out = True
                    continue

                selector.finish(position, processed=status == MessageStatus.PROCESSED)

                if selector.metrics is not None:
                    if status is None:
                        selector.metrics.misses.inc()
                    else:
                        selector.metrics.hits.inc()

                if status is not None:
                    return status

                continue

            if selector.cursor is None:
                if timed_out:
                    return InboxScanOutcome.CLAIM_TIMEOUT

                if searched_from_start:
                    return None

                searched_from_start = True

            if scan.pages >= selector.max_batches:
                return InboxScanOutcome.BUDGET_EXHAUSTED

            scan.pages += 1
            result = await self._search()

            if result is None:
                selector.processed = 0
                return None

            if isinstance(result, MessageStatus):
                selector.processed += 1
                return result

            selector.load(result)

    async def _claim(
        self, position: CandidatePosition, key: InboxCandidate, timeout_ms: int
    ) -> InboxPollResult:
        self._inbox.reset_selection()

        try:
            async with self._transactional_manager.transaction():
                try:
                    event = await self._inbox.claim(key, timeout_ms=timeout_ms)
                except BaseException:
                    self._inbox.reset_selection()
                    raise

                if event is None:
                    return None

                return await self._process_event(event)

        except InboxClaimTimeoutException:
            if self._inbox.has_selection:
                raise

            self.selector.finish(position, processed=False)

            if self.selector.metrics is not None:
                self.selector.metrics.claim_timeouts.inc()

            return InboxScanOutcome.CLAIM_TIMEOUT

        except BaseException as error:
            self._transaction_failed(error, position=position)
            raise

    async def _try_first(self) -> InboxCandidate | MessageStatus | None:
        self._inbox.reset_selection()

        try:
            async with self._transactional_manager.transaction():
                first = await self._inbox.try_first(subscription=self.subscription)

                if first is None or isinstance(first, InboxCandidate):
                    return first

                return await self._process_event(first)

        except InboxClaimTimeoutException:
            raise

        except BaseException as error:
            self._transaction_failed(error)
            raise

    async def _search(self) -> InboxCandidatePage | MessageStatus | None:
        selector = self.selector
        direct = (
            selector.blocked is None
            and selector.cursor is None
            and selector.can_try_first
        )
        blocked = selector.blocked

        if direct:
            first = await self._try_first()

            if not isinstance(first, InboxCandidate):
                return first

            blocked = first

        self._inbox.reset_selection()

        try:
            page = await selector.read(self._reader, blocked)
        except BaseException as error:
            failure = (
                DatabaseFailureClassifier.classify(error)
                if isinstance(error, Exception)
                else None
            )
            self._reset_after_failure(failure)
            raise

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
