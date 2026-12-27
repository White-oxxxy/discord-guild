import asyncio
import json
import sys
from argparse import ArgumentParser
from dataclasses import asdict

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.message_broker.partitions.ownership import KafkaOwnership
from src.infra.adapters.message_broker.partitions.recovery import PartitionAssessment


async def assess(group: str) -> list[PartitionAssessment]:
    async with create_container(process="consumer") as app, app() as request:
        ownership = await request.get(KafkaOwnership)
        return await ownership.assess(group)


if __name__ == "__main__":
    parser = ArgumentParser()
    parser.add_argument("--group", required=True)
    parser.add_argument("--consumers-stopped", action="store_true", required=True)
    report = asyncio.run(assess(parser.parse_args().group))
    json.dump([asdict(item) for item in report], sys.stdout, indent=2)
    sys.stdout.write("\n")
