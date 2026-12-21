import asyncio

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.bootstrap.ioc.container import create_container
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.event.member import (
    MemberFactTimeRevokedDomainEvent,
)
from src.domain.event.member_evidence import (
    MemberJoinTimeObservedDomainEvent,
)
from src.domain.event.member_reconciliation import MemberReassessmentOpenedDomainEvent
from src.domain.event_store.base import EventStore
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.entity import EntityIdValue
from src.infra.adapters.event_store.processor import MemberReassessmentProcessor
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.member_reassessment import (
    MemberReassessmentJobModel,
    ReassessmentJobStatus,
)
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.history import roles
from tests.fixtures.member_reassessment import MEMBER, run_paused_worker
from tests.ioc.database import engine_provider


@pytest.mark.parametrize("confirmation", ["before", "between", "absent"])
async def test_two_withdrawals_racing_with_late_confirmation(
    late_confirmation: MemberJoinTimeObservedDomainEvent,
    confirmation: str,
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    journal = await queue_request.get(MemberHistoryReader)
    first_ready, second_ready = asyncio.Event(), asyncio.Event()
    first_resume, second_resume = asyncio.Event(), asyncio.Event()

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as first,
        app() as second,
        asyncio.timeout(15),
        asyncio.TaskGroup() as group,
    ):
        worker = group.create_task(
            run_paused_worker(
                first, first_ready, first_resume, MemberReassessmentProcessor
            )
        )
        group.create_task(
            run_paused_worker(
                second, second_ready, second_resume, MemberReassessmentProcessor
            )
        )
        await first_ready.wait()
        await second_ready.wait()

        if confirmation == "between":
            first_resume.set()
            await worker

        if confirmation != "absent":
            async with session.begin():
                await store.save(
                    [late_confirmation], expected_version=AggregateVersion(4)
                )

        first_resume.set()
        second_resume.set()

    async with session.begin():
        jobs = list(await session.scalars(select(MemberReassessmentJobModel)))
        assert len(jobs) == 2
        assert all(
            job.status is ReassessmentJobStatus.COMPLETED and job.attempts == 1
            for job in jobs
        )

        member = await store.find_stream(MEMBER)
        assert member is not None
        history = await store.load(member)
        evidence = await store.load(late_confirmation.aggregate_id)

        if confirmation != "absent":
            assert evidence[-1].id == late_confirmation.id

        restored = GuildMemberAggregate.rehydrate(history)
        assert restored.roles == roles("33", "44")
        linked = list(
            await session.scalars(
                select(DomainEventModel.aggregate_id).where(
                    DomainEventModel.event_type
                    == MemberReassessmentOpenedDomainEvent.event_name
                )
            )
        )
        messages = list(await session.scalars(select(OutboxMessageModel.event_id)))

        if confirmation == "before":
            assert restored.joined_at == late_confirmation.evidence.joined_at
            assert not linked
            assert len(messages) == 1
            assert await journal.latest_position("11") == 4
            return

        assert restored.joined_at is None
        assert isinstance(history[-1], MemberFactTimeRevokedDomainEvent)
        assert len(messages) == 2
        assert await journal.latest_position("11") == 5
        (identity,) = linked
        review = MemberReconciliationAggregate.rehydrate(
            await store.load(EntityIdValue(identity))
        )
        assert review.current_version == AggregateVersion(2)
        assert review.trigger_ids == frozenset(job.trigger_event_id for job in jobs)
        assert review.result is None
