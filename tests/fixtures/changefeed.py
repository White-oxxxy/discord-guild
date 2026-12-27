import os
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from email.utils import format_datetime
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from httpx2 import AsyncClient, Response
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network
from testcontainers.core.wait_strategies import HttpWaitStrategy

from src.infra.db.models.base import BaseModel
from tests.factories.archive_cut.cleanup import ArchiveCollector
from tests.factories.archive_cut.manifest import archive_prefix
from tests.factories.archive_cut.storage import ChangefeedCuts
from tests.factories.block_history import append, timestamp
from tests.factories.changefeed import TABLES, manifest
from tests.factories.inventory_cleanup import CleanupResult
from tests.factories.inventory_failover.timing import FailoverSettings
from tests.factories.inventory_refresh import InventoryRefresher
from tests.factories.paged_inventory import export_inventory
from tests.factories.s3_inventory import publish, storage
from tests.fixtures.db import cockroach_server


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ChangefeedStand:
    database: str
    endpoint: str


def moto_server() -> DockerContainer:
    return (
        DockerContainer("motoserver/moto:5.1.14")
        .with_exposed_ports(5000)
        .waiting_for(HttpWaitStrategy(5000, "/"))
    )


async def enable_versioning(client: AsyncClient) -> None:
    config = (
        b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        b"<Status>Enabled</Status></VersioningConfiguration>"
    )
    response = await client.put("", params={"versioning": ""}, content=config)
    response.raise_for_status()


@pytest.fixture(scope="module")
def moto_endpoint() -> Iterator[str]:
    with moto_server() as server:
        yield f"http://{server.get_container_host_ip()}:{server.get_exposed_port(5000)}"


async def create_archive(moto_endpoint: str) -> tuple[str, str]:
    identity = uuid4().hex
    endpoint = f"{moto_endpoint}/data-{identity}"
    bucket = f"{moto_endpoint}/receipts-{identity}/"

    async with storage(endpoint) as client:
        for url in ("", bucket):
            (await client.put(url)).raise_for_status()

    return endpoint, bucket + "latest.json"


@pytest.fixture
async def inventory_archive(moto_endpoint: str) -> tuple[str, str]:
    return await create_archive(moto_endpoint)


@pytest.fixture
async def inventory_engine(migration_engine: AsyncEngine) -> AsyncEngine:
    async with migration_engine.begin() as connection:
        await connection.run_sync(
            BaseModel.metadata.create_all, tables=list(TABLES), checkfirst=False
        )

    return migration_engine


@pytest.fixture
async def inventory_refresher(
    inventory_engine: AsyncEngine,
    inventory_archive: tuple[str, str],
    tmp_path: Path,
) -> AsyncIterator[InventoryRefresher]:
    engine = inventory_engine
    async with engine.begin() as connection:
        await append(connection, UUID(int=1), 1, 35, (("history", "1"),))
        await append(connection, UUID(int=2), 1, 0, ())

    first = await export_inventory(
        engine, await timestamp(engine), tmp_path / "initial"
    )
    endpoint, checkpoint = inventory_archive
    async with storage(endpoint) as client:
        await publish(client, first, checkpoint, initialize=True)
        yield InventoryRefresher(engine=engine, client=client, checkpoint=checkpoint)


@pytest.fixture
async def changefeed_cuts(
    inventory_refresher: InventoryRefresher,
) -> ChangefeedCuts:
    return await ChangefeedCuts.open(
        engine=inventory_refresher.engine,
        feed=inventory_refresher.client,
        archive=inventory_refresher.client,
        checkpoint=inventory_refresher.checkpoint,
        job_id=11,
        generation=uuid4(),
    )


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ChangefeedFiles:
    marker: str
    files: dict[str, str]


@pytest.fixture
async def versioned_cuts(changefeed_cuts: ChangefeedCuts) -> ChangefeedCuts:
    await enable_versioning(changefeed_cuts.feed)
    return changefeed_cuts


async def collect_archive(
    cuts: ChangefeedCuts,
    now: datetime,
    *,
    grace: timedelta = timedelta(hours=1),
    page_size: int = 1,
) -> CleanupResult:
    async def set_time(response: Response) -> None:
        if str(response.request.url) == cuts.url:
            response.headers["date"] = format_datetime(now, usegmt=True)

    cuts.archive.event_hooks["response"].append(set_time)
    try:
        collector = ArchiveCollector(cuts=cuts, grace=grace, page_size=page_size)
        return await collector.run()
    finally:
        cuts.archive.event_hooks["response"].remove(set_time)


async def seed_changefeed(cuts: ChangefeedCuts, start: int, end: int) -> str:
    prefix = f"{archive_prefix(cuts.origin.generation)}2026-12-27/"
    marker = f"{prefix}999999.RESOLVED"
    if start == 0:
        (await cuts.feed.put(marker, content=b'{"resolved":"9999"}')).raise_for_status()

    for number in range(start, end):
        key = f"{prefix}{number:06d}-domain_events-1.ndjson"
        data = ('{"id":%d}' % number).encode().ljust(4095, b" ") + b"\n"
        (await cuts.feed.put(key, content=data)).raise_for_status()

    return marker


@pytest.fixture
async def changefeed_files(changefeed_cuts: ChangefeedCuts) -> ChangefeedFiles:
    prefix = f"{archive_prefix(changefeed_cuts.origin.generation)}2026-12-27/"
    marker = f"{prefix}00003.RESOLVED"
    files = {
        f"{prefix}00001-domain_events-1.ndjson": b'{"id": 1}\n',
        f"{prefix}00002-event_sequence_entries-1.ndjson": b'{"id": 2}\n',
    }

    client = changefeed_cuts.feed
    for key, body in files.items():
        (await client.put(key, content=body)).raise_for_status()

    resolved = b'{"resolved":"9223372036854775807.0000000000"}'
    (await client.put(marker, content=resolved)).raise_for_status()
    return ChangefeedFiles(marker=marker, files=manifest(files))


@pytest.fixture
def failover_settings() -> FailoverSettings:
    if os.getenv("GUILD_INVENTORY_FAILOVER_TIMING") == "1":
        return FailoverSettings()

    return FailoverSettings(
        poll_interval=0.25,
        renew_interval=0.25,
        silence_timeout=1,
        jitter=0,
    )


@pytest.fixture
def changefeed_stand() -> Iterator[ChangefeedStand]:
    with Network() as network:
        storage = moto_server().with_network(network).with_network_aliases("archive")
        database = cockroach_server(
            "start-single-node --insecure --store=type=mem,size=1GiB "
            "--cache=128MiB --max-sql-memory=256MiB"
        ).with_network(network)

        with storage, database:
            host = database.get_container_host_ip()
            port = database.get_exposed_port(26257)
            endpoint = storage.get_container_host_ip()
            yield ChangefeedStand(
                database=f"cockroachdb+asyncpg://root@{host}:{port}/defaultdb",
                endpoint=f"http://{endpoint}:{storage.get_exposed_port(5000)}/guildtest",
            )


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryStand:
    engine: AsyncEngine
    archive: tuple[str, str]


@pytest.fixture
async def inventory_stand(
    changefeed_stand: ChangefeedStand,
) -> AsyncIterator[InventoryStand]:
    host = changefeed_stand.endpoint.rsplit("/", 1)[0]
    engine = create_async_engine(changefeed_stand.database)
    try:
        yield InventoryStand(engine=engine, archive=await create_archive(host))
    finally:
        await engine.dispose()
