import asyncio
from argparse import ArgumentParser

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.message_broker.partitions.ownership import KafkaOwnership


async def initialize(group: str) -> None:
    async with create_container(process="consumer") as app, app() as request:
        ownership = await request.get(KafkaOwnership)
        await ownership.initialize(group)


if __name__ == "__main__":
    parser = ArgumentParser()
    parser.add_argument("--group", required=True)
    parser.add_argument("--new-group", action="store_true", required=True)
    parser.add_argument("--consumers-stopped", action="store_true", required=True)
    asyncio.run(initialize(parser.parse_args().group))
