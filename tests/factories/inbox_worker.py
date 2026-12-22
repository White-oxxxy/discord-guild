import asyncio
import sys
from dataclasses import replace

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)


async def run(*, pause: bool) -> None:
    completed = 0

    async with create_container() as app:
        while True:
            async with app() as request:
                processor = await request.get(InboxProcessor)
                session = await request.get(AsyncSession)

                async def record(message: BaseIntegrationEvent) -> None:
                    await session.execute(
                        text("INSERT INTO test_receipts (event_id) VALUES (:identity)"),
                        {"identity": message.event_id},
                    )

                    if pause and completed == 1:
                        print("in_transaction", flush=True)
                        await asyncio.Event().wait()

                if await replace(processor, _handle=record).process_next() is None:
                    return

                completed += 1


if __name__ == "__main__":
    asyncio.run(run(pause=sys.argv[1] == "pause"))
