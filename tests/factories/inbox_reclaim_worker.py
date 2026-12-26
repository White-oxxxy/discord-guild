import asyncio
import logging
import signal
import sys
from dataclasses import replace
from pathlib import Path
from time import monotonic
from unittest.mock import patch

from sqlalchemy import event as orm_event
from sqlalchemy import text
from sqlalchemy.orm import Session

from src.bootstrap.commands import InboxRunner
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.config.settings import InboxSettings
from src.infra.adapters.inbox_outbox.message import DeferralOutcome, MessageStatus
from src.infra.adapters.inbox_outbox.processors.inbox import (
    InboxPollResult,
    InboxProcessor,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.inbox_deferral import (
    reclaim_policy,
)


async def run(folder: Path, role: str, head: str, scenario: str, policy: str) -> None:
    logging.disable(logging.ERROR)
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    process = InboxProcessor.process_next
    defer = InboxProcessor._defer
    injected = False

    async def wait(name: str) -> None:
        async with asyncio.timeout(30):
            while not (folder / name).exists():
                await asyncio.sleep(0.01)

    async def observe(processor: InboxProcessor) -> InboxPollResult:
        selected = ""

        async def handle(event: BaseIntegrationEvent) -> None:
            nonlocal selected, injected
            selected = str(event.event_id)
            print("enter", selected, monotonic(), flush=True)
            if selected != head:
                await processor._handle(event)
                return

            adapter = processor._inbox
            assert isinstance(adapter, SQLAlchemyInboxAdapter)
            session = adapter._session
            writes: dict[str, list[str]] = {"domain_events": [], "outbox": []}

            def capture(db: Session, context: object) -> None:
                for model in db.new:
                    if isinstance(model, (DomainEventModel, OutboxMessageModel)):
                        writes[model.__tablename__].append(str(model.event_id))

            orm_event.listen(session.sync_session, "after_flush", capture)

            try:
                await processor._handle(event)
                await session.flush()
            finally:
                orm_event.remove(session.sync_session, "after_flush", capture)

            for table, keys in writes.items():
                print(table, *keys, flush=True)

            if injected:
                return

            injected = True

            if role == "owner":
                (folder / "held").touch()
                await wait("release")

                if scenario == "success":
                    return

            async with asyncio.timeout(0.2):
                await session.execute(text("SELECT pg_sleep(5)"))

        adapter = processor._inbox
        assert isinstance(adapter, SQLAlchemyInboxAdapter)
        session = adapter._session.sync_session
        queries = 0

        def count(statement: object) -> None:
            nonlocal queries
            queries += 1

        orm_event.listen(session, "do_orm_execute", count)

        try:
            result = await process(replace(processor, _handle=handle))
        finally:
            orm_event.remove(session, "do_orm_execute", count)

        if result is None:
            print(
                "empty", processor.subscription.value, monotonic(), queries, flush=True
            )

        if result == MessageStatus.PROCESSED:
            print("done", selected, monotonic(), flush=True)
            (folder / selected).touch()

        return result

    async def save(
        processor: InboxProcessor, *, delay_ms: int, code: str, timeout: bool
    ) -> DeferralOutcome:
        assert timeout
        if role == "first":
            (folder / "rollback").touch()
            await wait("defer")

        status = await defer(processor, delay_ms=delay_ms, code=code, timeout=timeout)

        print(status, head, monotonic(), flush=True)
        (folder / f"{role}-{status}").touch()
        return status

    async with create_container() as app:
        runner = InboxRunner(app=app, settings=await app.get(InboxSettings))

        if role == "owner":
            await wait("start-owner")

        with (
            reclaim_policy(policy),
            patch.object(InboxProcessor, "process_next", observe),
            patch.object(InboxProcessor, "_defer", save),
        ):
            await runner.run(stop)


if __name__ == "__main__":
    asyncio.run(
        run(Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5])
    )
