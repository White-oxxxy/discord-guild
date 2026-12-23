from dataclasses import replace
from typing import Literal

from dishka import AsyncContainer
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.infra.adapters.inbox_outbox.candidate import InboxCandidatePage
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxCandidateReader
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.fixtures.member_recovery import MemberRecoveryTrace

type CandidateSearch = Literal[
    "default",
    "direct",
    "known",
    "page",
    "snapshot",
    "once",
    "refill",
    "paged",
    "expired",
]


async def read_candidates(
    app: AsyncContainer, *, historical: bool
) -> InboxCandidatePage:
    selector = (await app.get(InboxSelectors)).command

    async with app() as request:
        session = await request.get(AsyncSession)
        reader = await request.get(InboxCandidateReader)
        async with session.begin():
            if historical:
                await session.execute(text("SET TRANSACTION AS OF SYSTEM TIME '-1s'"))

            return await selector.read(reader, blocked=None)


async def available_candidates(
    app: AsyncContainer, page: InboxCandidatePage, *, pending_only: bool = False
) -> InboxCandidatePage:
    row = InboxDeliveryModel
    identities = [position[1] for position, _ in page.heads]
    statement = select(row.id).where(row.id.in_(identities))
    if pending_only:
        statement = statement.where(row.status == MessageStatus.PENDING)
    statement = statement.with_for_update(skip_locked=True)

    async with app() as request:
        session = await request.get(AsyncSession)
        async with session.begin():
            available = set(await session.scalars(statement))
            await session.rollback()

    return replace(
        page, heads=tuple(head for head in page.heads if head[0][1] in available)
    )


async def prepare_candidates(
    app: AsyncContainer,
    search: CandidateSearch,
    trace: MemberRecoveryTrace,
    known: InboxCandidatePage | None,
) -> None:
    selector = (await app.get(InboxSelectors)).command
    assert selector.first() is None

    if search == "known":
        assert known is not None
        page = replace(known, heads=known.heads[1:])
    elif search in ("page", "snapshot"):
        page = await read_candidates(app, historical=search == "snapshot")
        trace.record("page")
        if search == "snapshot":
            page = await available_candidates(app, page)
            trace.record("probe")
    else:
        return

    selector.load(page)
    trace.record("loaded")
    print(
        f"phase=candidate_keys search={search} keys={[key.queue_key for _, key in page.heads]}",
        flush=True,
    )
