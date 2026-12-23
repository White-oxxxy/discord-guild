import asyncio
import logging
import os
import signal
import sys
from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path
from time import monotonic
from unittest.mock import patch
from uuid import uuid4

from asyncpg import Connection
from sqlalchemy import event
from sqlalchemy.engine import AdaptedConnection
from sqlalchemy.ext.asyncio import AsyncEngine

from src.bootstrap.commands import InboxRunner
from src.bootstrap.config import load_process_config
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.message import DeferralOutcome, MessageStatus
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.inbox_outbox.processors.resilient import ResilientInboxProcessor
from src.infra.adapters.inbox_outbox.settings import InboxSettings
from src.infra.config_loader import load_config
from src.infra.db.settings import CockroachSettings
from tests.factories.inbox_pool import PoolProbe
from tests.factories.reconnect_jitter import observe_recovery


async def mark_session(connection: Connection) -> None:
    try:
        status = await PoolProbe(prepare=True).read_status(connection)
        assert status == "PENDING"
        name = f"guild-memory-{os.getpid()}-{uuid4().hex}"
        await connection.execute(f"SET application_name = '{name}'", timeout=2)
    except BaseException:
        connection.terminate()
        raise


def prepare_session(dbapi: AdaptedConnection, record: object) -> None:
    dbapi.run_async(mark_session)


async def run(path: Path, *, mode: str) -> None:
    logging.disable(logging.CRITICAL)
    config = load_process_config("commands", "config/config.toml")
    target = load_config(CockroachSettings, "cockroach")
    assert config.cockroach is not None
    database = replace(
        config.cockroach,
        host=target.host,
        port=target.port,
        database=target.database,
        user=target.user,
        password=target.password,
    )
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)

    assert config.inbox is not None
    inbox = config.inbox

    if mode == "breaker":
        inbox = replace(
            inbox,
            circuit_breaker=replace(
                inbox.circuit_breaker, initial_delay_seconds=3, max_delay_seconds=8
            ),
        )

    async def fixed(
        handler: ResilientInboxProcessor[InboxProcessor], *, delay_ms: int
    ) -> MessageStatus | DeferralOutcome | None:
        return await handler._processor.process_with_recovery(delay_ms=delay_ms)

    guard = (
        patch.object(ResilientInboxProcessor, "process_next", fixed)
        if mode == "fixed"
        else nullcontext()
    )

    with guard, path.open("w", buffering=1) as trace:
        async with create_container(
            config=replace(config, cockroach=database, inbox=inbox)
        ) as app:
            engine = await app.get(AsyncEngine)

            if mode == "memory":
                event.listen(engine.sync_engine, "connect", prepare_session)

            @event.listens_for(type(engine.sync_engine.dialect), "do_connect")
            def attempt(*args: object) -> None:
                print("attempt", monotonic(), file=trace)

            @event.listens_for(engine.sync_engine, "connect")
            def connected(*args: object) -> None:
                print("connected", monotonic(), file=trace)

            runner = InboxRunner(app=app, settings=await app.get(InboxSettings))
            if mode in ("baseline", "jitter"):
                with observe_recovery(engine, trace, mode=mode, seed=int(sys.argv[3])):
                    await runner.run(stop)
            else:
                await runner.run(stop)


if __name__ == "__main__":
    asyncio.run(run(Path(sys.argv[1]), mode=sys.argv[2]))
