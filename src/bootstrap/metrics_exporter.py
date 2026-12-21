import asyncio
import signal
from contextlib import suppress

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.log.config import LoggingConfig
from src.infra.adapters.log.main import configure_logging
from src.infra.adapters.metrics.factory import MetricsServer
from src.infra.adapters.metrics.sampler import BacklogSampler


async def main() -> None:
    async with create_container(process="exporter") as app:
        configure_logging(await app.get(LoggingConfig))
        sampler = await app.get(BacklogSampler)
        await app.get(MetricsServer)

        loop = asyncio.get_running_loop()
        task = asyncio.create_task(sampler.run())

        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, task.cancel)

        try:
            with suppress(asyncio.CancelledError):
                await task
        finally:
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.remove_signal_handler(sig)


if __name__ == "__main__":
    asyncio.run(main())
