from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from httpx2 import AsyncClient
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network
from testcontainers.core.wait_strategies import HttpWaitStrategy

from src.infra.db.models.base import BaseModel
from tests.factories.block_history import append, timestamp
from tests.factories.changefeed import TABLES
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
