import asyncio
import sys
from time import perf_counter

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from tests.factories.guarded_processor import register_barrier
from tests.ioc.database import engine_provider


async def run() -> None:
    engine = create_async_engine(sys.argv[1])
    try:
        async with create_container(engine_provider(engine)) as app, app() as scope:
            session = await scope.get(AsyncSession)
            async with session.begin():
                await session.execute(text("SELECT 1"))

            print("ready", flush=True)
            signal = await asyncio.to_thread(input)
            assert signal == "check"
            try:
                async with session.begin():
                    await session.execute(
                        text("""
                        SELECT revision FROM directory_progress
                        WHERE guild_id = '11' FOR UPDATE NOWAIT
                    """)
                    )
            except DBAPIError as error:
                if getattr(error.orig, "sqlstate", None) != "55P03":
                    raise
            else:
                raise AssertionError("Expected the handler to own the progress row")
            print("locked", flush=True)

            started = perf_counter()
            await TransactionRetry().run(lambda: register_barrier(scope))
            print(f"registered {(perf_counter() - started) * 1000:.3f}", flush=True)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(run())
