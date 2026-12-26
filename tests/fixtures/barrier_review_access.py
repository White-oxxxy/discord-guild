import ssl
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile

import pytest_asyncio
from sqlalchemy import URL
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import ExecWaitStrategy

from src.infra.db.models.base import BaseModel

_CERTS = "/tmp/review-certs"
_CLI = ["cockroach", "sql", "--host=localhost", f"--certs-dir={_CERTS}"]
_START = rf"""
umask 077
mkdir {_CERTS}
set -- --certs-dir={_CERTS} --ca-key=/tmp/review-ca.key

cockroach cert create-ca "$@" --lifetime=2h
cockroach cert create-node localhost 127.0.0.1 "$@" --lifetime=1h

for user in root test_executor test_auditor test_worker; do
    cockroach cert create-client "$user" "$@" --lifetime=1h
done

exec cockroach start-single-node \
    --certs-dir={_CERTS} \
    --listen-addr=0.0.0.0:26257 \
    --advertise-addr=localhost:26257 \
    --store=type=mem,size=1GiB \
    --cache=96MiB \
    --max-sql-memory=128MiB
"""


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReviewDatabase:
    owner: AsyncEngine
    executor: AsyncEngine
    auditor: AsyncEngine
    worker: AsyncEngine


def _client_context(server: DockerContainer, user: str) -> ssl.SSLContext:
    authority = server.exec(["cat", f"{_CERTS}/ca.crt"])
    assert authority.exit_code == 0

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_verify_locations(cadata=authority.output.decode())

    with NamedTemporaryFile() as chain:
        identity = server.exec(
            ["cat", f"{_CERTS}/client.{user}.crt", f"{_CERTS}/client.{user}.key"]
        )
        assert identity.exit_code == 0

        chain.write(identity.output)
        chain.flush()
        context.load_cert_chain(chain.name)

    return context


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def review_database() -> AsyncIterator[ReviewDatabase]:
    server = (
        DockerContainer("cockroachdb/cockroach:v25.4.3")
        .with_kwargs(entrypoint=["/bin/sh", "-ec"])
        .with_command([_START])
        .with_exposed_ports(26257)
        .waiting_for(
            ExecWaitStrategy([*_CLI, "-e", "SELECT 1"]).with_startup_timeout(30)
        )
    )

    with server:
        url = URL.create(
            "cockroachdb+asyncpg",
            host=server.get_container_host_ip(),
            port=int(server.get_exposed_port(26257)),
            database="defaultdb",
        )

        async with AsyncExitStack() as stack:

            def client(user: str) -> AsyncEngine:
                engine = create_async_engine(
                    url.set(username=user),
                    connect_args={"ssl": _client_context(server, user)},
                    hide_parameters=True,
                )
                stack.push_async_callback(engine.dispose)

                return engine

            owner = client("root")

            async with owner.begin() as connection:
                await connection.run_sync(
                    BaseModel.metadata.create_all, checkfirst=False
                )
                await connection.exec_driver_sql("CREATE USER test_worker")
                await connection.exec_driver_sql(
                    "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE "
                    "public.inbox_messages, public.inbox_deliveries, "
                    "public.kafka_quarantine TO test_worker"
                )

            script = Path("src/infra/db/permissions/barrier_review.sql").read_text()
            setup = server.exec([*_CLI, "-e", script])
            assert setup.exit_code == 0, setup.output.decode()

            async with owner.begin() as connection:
                await connection.exec_driver_sql("CREATE USER test_executor")
                await connection.exec_driver_sql("CREATE USER test_auditor")
                await connection.exec_driver_sql(
                    "GRANT guild_review_executor TO test_executor"
                )
                await connection.exec_driver_sql(
                    "GRANT guild_review_auditor TO test_auditor"
                )

            yield ReviewDatabase(
                owner=owner,
                executor=client("test_executor"),
                auditor=client("test_auditor"),
                worker=client("test_worker"),
            )
