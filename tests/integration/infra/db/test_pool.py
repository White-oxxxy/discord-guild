import asyncio
from contextlib import AsyncExitStack
from time import monotonic
from unittest.mock import patch

import pytest
from sqlalchemy import make_url, text
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from src.infra.db.availability import is_database_unavailable
from src.infra.db.factory import CockroachEngineFactory
from src.infra.db.settings import CockroachSettings
from tests.fixtures.network import ConnectionCut


@pytest.mark.parametrize("overflow", [0, 1])
async def test_exhausted_pool_recovers(cockroach_url: str, overflow: int) -> None:
    settings = CockroachSettings(
        host="localhost",
        database="defaultdb",
        user="root",
        pool_size=1,
        max_overflow=overflow,
        pool_timeout_seconds=1,
    )
    engine = CockroachEngineFactory(_settings=settings).create(
        url=make_url(cockroach_url)
    )

    async with AsyncExitStack() as stack:
        stack.push_async_callback(engine.dispose)

        for _ in range(overflow):
            await stack.enter_async_context(engine.connect())

        async with engine.connect() as busy:
            start = monotonic()

            with pytest.raises(PoolTimeoutError) as error:
                async with asyncio.timeout(5), engine.connect():
                    pytest.fail("Pool exceeded configured capacity")

            assert 0.9 <= monotonic() - start < 5
            assert not is_database_unavailable(error.value)
            assert await busy.scalar(text("SELECT 1")) == 1

        async with engine.connect() as recovered:
            assert await recovered.scalar(text("SELECT 1")) == 1


async def test_unresponsive_sql_handshake_times_out() -> None:
    accepted = asyncio.Event()
    clients: list[asyncio.StreamWriter] = []

    def stall(_reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        clients.append(writer)
        accepted.set()

    async with await asyncio.start_server(stall, "127.0.0.1", 0) as server:
        settings = CockroachSettings(
            host="127.0.0.1",
            port=server.sockets[0].getsockname()[1],
            database="defaultdb",
            user="root",
            connect_timeout_seconds=1,
        )
        engine = CockroachEngineFactory(_settings=settings).create()

        try:
            start = monotonic()

            async with asyncio.timeout(5):
                with pytest.raises(TimeoutError) as error:
                    async with engine.connect():
                        pytest.fail("Unexpected SQL connection")

            assert accepted.is_set()
            assert 0.9 <= monotonic() - start < 5
            assert is_database_unavailable(error.value)
        finally:
            await engine.dispose()

            for writer in clients:
                writer.close()
                await writer.wait_closed()


@pytest.mark.parametrize("during_ping", [False, True])
async def test_silent_connection_times_out(
    cockroach_url: str, during_ping: bool
) -> None:
    url = make_url(cockroach_url)
    settings = CockroachSettings(
        host="localhost",
        database="defaultdb",
        user="root",
        pool_size=1,
        max_overflow=0,
        command_timeout_seconds=1,
    )
    engine = CockroachEngineFactory(_settings=settings).create(url=url)
    loop = asyncio.get_running_loop()
    cut = ConnectionCut(url.port or 26257)

    try:
        async with asyncio.timeout(12):
            with patch.object(loop, "create_connection", cut.open):
                async with engine.connect() as connection:
                    assert await connection.scalar(text("SELECT 1")) == 1

                active = [t for t in cut.transports if not t.is_closing()]
                assert active

                if during_ping:
                    for transport in active:
                        transport.pause_reading()

                start = monotonic()

                with pytest.raises(TimeoutError) as error:
                    async with engine.connect() as connection:
                        assert not during_ping
                        await connection.scalar(text("SELECT 1"))

                        for transport in active:
                            transport.pause_reading()

                        await connection.scalar(text("SELECT 2"))

                assert 0.9 <= monotonic() - start < 8
                assert not is_database_unavailable(error.value)

                async with engine.connect() as recovered:
                    assert await recovered.scalar(text("SELECT 3")) == 3
    finally:
        for transport in cut.transports:
            transport.resume_reading()

        await engine.dispose()
