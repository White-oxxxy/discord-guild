import os
from collections import defaultdict
from dataclasses import replace
from statistics import median, quantiles
from time import perf_counter_ns

import pytest
from dishka import AsyncContainer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.db.factory import CockroachSessionFactory
from src.infra.db.session import WriteSession
from src.infra.db.settings import CockroachSettings
from src.infra.readers.directory_position import SQLAlchemyDirectoryPositionReader

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_READ_TIMINGS") != "1", reason="Run read timings separately"
)


@pytest.mark.parametrize("queries", [1, 3])
async def test_projection_read_timings(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    queries: int,
) -> None:
    writer = await queue_request.get(WriteSession)

    async with writer.begin():
        await writer.execute(
            text(
                "INSERT INTO directory_progress (guild_id, applied_position) "
                "SELECT i::STRING, i FROM generate_series(1, 1024) AS t(i)"
            )
        )

    modes = ("SERIALIZABLE", "READ COMMITTED")
    settings = await queue_request.get(CockroachSettings)
    factories = {
        mode: CockroachSessionFactory(
            _settings=replace(settings, read_isolation_level=mode),
        ).create_read_sessionmaker(migration_engine)
        for mode in modes
    }

    samples: dict[str, list[float]] = defaultdict(list)

    for index in range(6):
        for mode in modes if index % 2 == 0 else reversed(modes):
            factory = factories[mode]
            block = []

            for iteration in range(120):
                key = (index * 100 + iteration) % 1022 + 1
                start = perf_counter_ns()

                async with factory.begin() as session:
                    reader = SQLAlchemyDirectoryPositionReader(_session=session)

                    for position in range(key, key + queries):
                        assert await reader.applied_position(str(position)) == position

                if iteration >= 20:
                    block.append((perf_counter_ns() - start) / 1_000_000)

            samples[mode].extend(block)
            print(queries, mode, index, round(median(block), 3))

    for mode, series in samples.items():
        p95 = quantiles(series, n=100, method="inclusive")[94]
        print(queries, mode, "median/p95 ms", median(series), p95)
