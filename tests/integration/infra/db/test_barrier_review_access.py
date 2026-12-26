from dataclasses import asdict, replace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import insert, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import DBAPIError

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.adapters.barrier_resolution import (
    SQLAlchemyBarrierResolutionAdapter,
)
from src.infra.adapters.inbox_outbox.exception.review import (
    BarrierReviewDeniedException,
)
from src.infra.adapters.inbox_outbox.ports.review import (
    BarrierResolution,
    BarrierReviewAuthorizer,
    BarrierReviewReader,
)
from src.infra.adapters.inbox_outbox.review.types import (
    BarrierResolutionOutcome,
    BarrierReviewReason,
    ConfirmBarrierReview,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildRoleObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.db.models.quarantine import InboxBarrierResolutionModel
from tests.factories.barrier_review import (
    confirm_review,
    review_access,
    snapshot_review,
)
from tests.factories.barrier_setup import (
    admit_duplicate_checkpoint,
    admit_role_snapshot,
)
from tests.fixtures.barrier_review_access import ReviewDatabase
from tests.ioc.database import engine_provider

pytestmark = pytest.mark.asyncio(loop_scope="module")


def _insufficient_privilege(error: DBAPIError) -> bool:
    return getattr(error.orig, "sqlstate", None) == "42501"


async def test_review_connections_have_distinct_identities(
    review_database: ReviewDatabase,
) -> None:
    for engine, user in (
        (review_database.executor, "test_executor"),
        (review_database.auditor, "test_auditor"),
        (review_database.worker, "test_worker"),
    ):
        async with engine.connect() as connection:
            assert await connection.scalar(text("SELECT current_user")) == user

    async with review_database.worker.connect() as connection:
        await connection.exec_driver_sql(
            "SELECT event_id FROM public.inbox_messages LIMIT 1"
        )
        await connection.exec_driver_sql(
            "SELECT id FROM public.inbox_deliveries LIMIT 1"
        )
        await connection.exec_driver_sql(
            "SELECT payload FROM public.kafka_quarantine LIMIT 1"
        )


async def _check_revoked_insert(
    database: ReviewDatabase,
    resolution: BarrierResolution,
    request: ConfirmBarrierReview,
) -> None:
    async with database.owner.begin() as connection:
        await connection.exec_driver_sql(
            "REVOKE INSERT ON TABLE public.inbox_barrier_resolutions FROM guild_review_executor"
        )

    try:
        with pytest.raises(DBAPIError, check=_insufficient_privilege):
            await resolution.confirm(request)

    finally:
        async with database.owner.begin() as connection:
            await connection.exec_driver_sql(
                "GRANT INSERT ON TABLE public.inbox_barrier_resolutions TO guild_review_executor"
            )


@pytest.mark.parametrize(
    "reason",
    [BarrierReviewReason.LEGACY_SNAPSHOT, BarrierReviewReason.DUPLICATE_CHECKPOINT],
)
async def test_executor_confirms_only_an_approved_case_with_a_durable_audit(
    review_database: ReviewDatabase,
    role_observed: GuildRoleObservedIntegrationEvent,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    reason: BarrierReviewReason,
) -> None:
    async with (
        create_container(engine_provider(review_database.owner)) as app,
        app() as scope,
    ):
        if reason is BarrierReviewReason.LEGACY_SNAPSHOT:
            barrier_id = await admit_role_snapshot(scope, role_observed)
        else:
            barrier_id = await admit_duplicate_checkpoint(
                scope, coverage_changed, offset=1
            )

    async with (
        create_container(engine_provider(review_database.executor)) as executor,
        executor() as scope,
    ):
        reader = await scope.get(BarrierReviewReader)
        review = await reader.get(barrier_id)
        assert review is not None and review.reason is reason
        request = confirm_review(review)
        adapter = await scope.get(BarrierResolution)
        assert isinstance(adapter, SQLAlchemyBarrierResolutionAdapter)

        with pytest.raises(BarrierReviewDeniedException):
            await adapter.confirm(request)

        access = review_access(request)
        authorizer = AsyncMock(spec=BarrierReviewAuthorizer)
        authorizer.authorize.return_value = access
        trusted = replace(adapter, _authorizer=authorizer)

        with pytest.raises(BarrierReviewDeniedException):
            await trusted.confirm(replace(request, case_id=uuid4()))

        await _check_revoked_insert(review_database, trusted, request)
        assert await reader.get(barrier_id) == review

        assert await trusted.confirm(request) is BarrierResolutionOutcome.RELEASED
        assert (
            await trusted.confirm(request) is BarrierResolutionOutcome.ALREADY_RELEASED
        )
        assert await reader.get(barrier_id) is None

    audit = InboxBarrierResolutionModel
    query = select(audit.request_id, audit.case_id, audit.operator_id).where(
        audit.barrier_id == barrier_id
    )

    async with review_database.auditor.connect() as connection:
        decision = (await connection.execute(query)).one()
        assert decision == (request.request_id, request.case_id, access.principal_id)


async def test_only_executor_can_append_and_both_review_roles_can_read(
    review_database: ReviewDatabase,
) -> None:
    audit = InboxBarrierResolutionModel
    review = snapshot_review()
    request = confirm_review(review)
    operator_id = uuid4()
    record = insert(audit).values(
        **asdict(review),
        request_id=request.request_id,
        case_id=request.case_id,
        operator_id=operator_id,
    )

    for client in (review_database.auditor, review_database.worker):
        with pytest.raises(DBAPIError, check=_insufficient_privilege):
            async with client.begin() as connection:
                await connection.execute(record)

    async with review_database.executor.begin() as connection:
        await connection.execute(record)

    recorded = select(audit.operator_id).where(audit.request_id == request.request_id)

    for client in (review_database.executor, review_database.auditor):
        async with client.connect() as connection:
            assert await connection.scalar(recorded) == operator_id

    with pytest.raises(DBAPIError, check=_insufficient_privilege):
        async with review_database.worker.connect() as connection:
            await connection.scalar(recorded)


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE public.inbox_barrier_resolutions SET case_id = gen_random_uuid()",
        "DELETE FROM public.inbox_barrier_resolutions",
        "TRUNCATE TABLE public.inbox_barrier_resolutions",
        "ALTER TABLE public.inbox_barrier_resolutions ADD COLUMN untrusted STRING",
        "DROP TABLE public.inbox_barrier_resolutions",
        "GRANT DELETE ON TABLE public.inbox_barrier_resolutions TO test_worker",
        "GRANT guild_review_executor TO test_worker",
        "GRANT guild_review_auditor TO test_worker",
    ],
)
async def test_review_roles_cannot_change_existing_decisions_or_delegate(
    review_database: ReviewDatabase, statement: str
) -> None:
    for client in (
        review_database.executor,
        review_database.auditor,
        review_database.worker,
    ):
        with pytest.raises(DBAPIError, check=_insufficient_privilege):
            async with client.begin() as connection:
                await connection.exec_driver_sql(statement)


async def test_executor_cannot_replace_an_earlier_decision_by_upsert(
    review_database: ReviewDatabase,
) -> None:
    audit = InboxBarrierResolutionModel
    review = snapshot_review()
    request = confirm_review(review)
    record = pg_insert(audit).values(
        **asdict(review),
        request_id=request.request_id,
        case_id=request.case_id,
        operator_id=uuid4(),
    )

    async with review_database.executor.begin() as connection:
        await connection.execute(record)

    rewrite = record.on_conflict_do_update(
        index_elements=[audit.request_id], set_={"operator_id": uuid4()}
    )

    with pytest.raises(DBAPIError, check=_insufficient_privilege):
        async with review_database.executor.begin() as connection:
            await connection.execute(rewrite)


async def test_executor_can_only_read_quarantine_metadata(
    review_database: ReviewDatabase,
) -> None:
    async with review_database.executor.connect() as connection:
        result = await connection.exec_driver_sql(
            "SELECT * FROM public.inbox_review_quarantine LIMIT 1"
        )
        assert tuple(result.keys()) == ("id", "version", "status", "admitted_event_id")

    with pytest.raises(DBAPIError, check=_insufficient_privilege):
        async with review_database.executor.connect() as connection:
            await connection.exec_driver_sql(
                "SELECT key, headers, payload FROM public.kafka_quarantine LIMIT 1"
            )


@pytest.mark.parametrize(
    "statement",
    [
        "INSERT INTO public.directory_progress (guild_id, applied_position) VALUES ('12', 0)",
        "DELETE FROM public.directory_progress WHERE false",
        "DELETE FROM public.domain_events WHERE false",
        "DELETE FROM public.inbox_messages WHERE false",
        "DELETE FROM public.inbox_deliveries WHERE false",
        "DELETE FROM public.kafka_quarantine WHERE false",
        "DELETE FROM public.directory_observations WHERE false",
        "UPDATE public.inbox_processing_barriers SET awaiting_route = false WHERE false",
    ],
)
async def test_executor_cannot_rewrite_the_evidence_or_create_progress(
    review_database: ReviewDatabase, statement: str
) -> None:
    with pytest.raises(DBAPIError, check=_insufficient_privilege):
        async with review_database.executor.begin() as connection:
            await connection.exec_driver_sql(statement)


@pytest.mark.parametrize(
    "relation",
    [
        "kafka_quarantine",
        "inbox_review_quarantine",
        "inbox_messages",
        "inbox_deliveries",
        "directory_progress",
        "directory_observations",
        "aggregate_streams",
        "domain_events",
        "inbox_processing_barriers",
    ],
)
async def test_auditor_cannot_read_the_inbox_quarantine_or_event_store(
    review_database: ReviewDatabase, relation: str
) -> None:
    with pytest.raises(DBAPIError, check=_insufficient_privilege):
        async with review_database.auditor.connect() as connection:
            await connection.exec_driver_sql(f"SELECT * FROM public.{relation} LIMIT 1")
