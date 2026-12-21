import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.command.member.reassess_member_reconciliation.command import (
    ReassessMemberReconciliationCommand,
)
from src.application.command.member.reassess_member_reconciliation.handler import (
    ReassessMemberReconciliationCommandHandler,
)
from src.application.command.member.review.exception import (
    ManualMemberReviewRequiredException,
)
from src.application.ports.transactional_manager import TransactionalManager
from src.domain.event.member_reconciliation import (
    MemberReconciliationAcceptedDomainEvent,
)
from src.domain.event_store.exception import (
    CorruptedStreamException,
    OptimisticLockException,
)
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.member_reassessment import (
    MemberReassessmentJobModel,
    ReassessmentJobStatus,
)

logger = logging.getLogger(__name__)

MAX_ATTEMPTS = 5
MAX_CONFLICT_ATTEMPTS = 3


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberReassessmentProcessor:
    _session: AsyncSession
    _transactional_manager: TransactionalManager
    _events: DomainEventModelMapper
    _handler: ReassessMemberReconciliationCommandHandler
    _retry: TransactionRetry

    async def process_next(self) -> ReassessmentJobStatus | None:
        selected: tuple[UUID, UUID, int] | None = None

        async def execute() -> ReassessmentJobStatus | None:
            nonlocal selected
            async with self._transactional_manager.transaction():
                job = await self._claim(selected)

                if job is None:
                    return None

                selected = (job.result_event_id, job.trigger_event_id, job.attempts)
                command = await self._command(job)

                try:
                    await self._handler.handle(command)

                except ManualMemberReviewRequiredException as error:
                    job.status = ReassessmentJobStatus.MANUAL
                    job.last_error_code = type(error).__name__

                else:
                    job.status = ReassessmentJobStatus.COMPLETED
                    job.last_error_code = None

                job.attempts += 1
                return job.status

        try:
            for attempt in range(1, MAX_CONFLICT_ATTEMPTS):
                try:
                    return await self._retry.run(execute)

                except OptimisticLockException:
                    logger.warning(
                        "Retrying member reassessment", extra={"attempt": attempt}
                    )

            return await self._retry.run(execute)

        except Exception as error:
            if selected is None:
                raise

            result, trigger, attempts = selected
            logger.exception(
                "Member reassessment failed",
                extra={
                    "result_event_id": result,
                    "trigger_event_id": trigger,
                    "attempt": attempts + 1,
                },
            )
            code = type(error).__name__
            return await self._retry.run(
                lambda: self._record_failure(result, trigger, attempts, code)
            )

    async def _claim(
        self, selected: tuple[UUID, UUID, int] | None
    ) -> MemberReassessmentJobModel | None:
        job = MemberReassessmentJobModel
        statement = (
            select(job)
            .where(
                job.status == ReassessmentJobStatus.PENDING,
                job.next_attempt_at <= func.now(),
            )
            .order_by(job.next_attempt_at, job.result_event_id, job.trigger_event_id)
            .limit(1)
            .execution_options(populate_existing=True)
        )

        if selected is not None:
            result, trigger, attempts = selected
            statement = statement.where(
                job.result_event_id == result,
                job.trigger_event_id == trigger,
                job.attempts == attempts,
            )

        return await self._session.scalar(
            statement.with_for_update(skip_locked=selected is None)
        )

    async def _command(
        self, job: MemberReassessmentJobModel
    ) -> ReassessMemberReconciliationCommand:
        row = await self._session.scalar(
            select(DomainEventModel).where(
                DomainEventModel.event_id == job.result_event_id
            )
        )
        result = self._events.from_orm(row) if row is not None else None

        if not isinstance(result, MemberReconciliationAcceptedDomainEvent):
            raise CorruptedStreamException()

        return ReassessMemberReconciliationCommand(
            guild_id=result.key.guild_id.value,
            user_id=result.key.user_id.value,
            decision_id=result.decision_id,
            result_event_id=result.id,
            trigger_event_id=job.trigger_event_id,
            decided_at=max(datetime.now(UTC), result.decided_at),
        )

    async def _record_failure(
        self, result: UUID, trigger: UUID, attempts: int, code: str
    ) -> ReassessmentJobStatus | None:
        job = MemberReassessmentJobModel
        status = (
            ReassessmentJobStatus.FAILED
            if attempts + 1 >= MAX_ATTEMPTS
            else ReassessmentJobStatus.PENDING
        )
        statement = (
            update(job)
            .where(
                job.result_event_id == result,
                job.trigger_event_id == trigger,
                job.status == ReassessmentJobStatus.PENDING,
                job.attempts == attempts,
            )
            .values(
                status=status,
                attempts=attempts + 1,
                last_error_code=code,
                next_attempt_at=func.now()
                + timedelta(seconds=2 ** min(attempts, MAX_ATTEMPTS)),
            )
            .returning(job.status)
            .execution_options(synchronize_session=False)
        )

        async with self._transactional_manager.transaction():
            return await self._session.scalar(statement)
