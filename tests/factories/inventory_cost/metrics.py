import asyncio
import sys
from dataclasses import dataclass
from resource import RUSAGE_SELF, getrusage

from httpx2 import Response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Reads:
    pages: int
    returned: int
    kv_rows: int
    kv_bytes: int
    select_ms: float


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Traffic:
    gets: int
    puts: int
    downloaded: int
    uploaded: int
    not_modified: int = 0


def peak_rss_bytes() -> int:
    unit = 1 if sys.platform == "darwin" else 1024
    return getrusage(RUSAGE_SELF).ru_maxrss * unit


def transfer(responses: list[Response]) -> Traffic:
    gets = []
    puts = []
    not_modified = 0

    for response in responses:
        request = response.request
        if response.status_code == 304:
            assert request.method == "GET" and "if-none-match" in request.headers
            assert response.num_bytes_downloaded == 0
            not_modified += 1
            continue

        response.raise_for_status()
        if request.method == "GET":
            assert response.num_bytes_downloaded == int(
                response.headers["content-length"]
            )
            gets.append(response.num_bytes_downloaded)
        else:
            assert request.method == "PUT"
            puts.append(int(request.headers["content-length"]))

    return Traffic(
        gets=len(gets) + not_modified,
        puts=len(puts),
        downloaded=sum(gets),
        uploaded=sum(puts),
        not_modified=not_modified,
    )


async def read_statistics(engine: AsyncEngine, application: str, pages: int) -> Reads:
    statement = text("""
        WITH reads AS (
            SELECT (statistics->'statistics'->>'cnt')::INT AS calls,
                   statistics->'statistics' AS metrics
              FROM crdb_internal.statement_statistics
             WHERE app_name = :application
               AND metadata->>'query' LIKE 'SELECT % FROM %'
        )
        SELECT sum(calls),
               round(sum(calls * (metrics->'numRows'->>'mean')::DECIMAL)),
               round(sum(calls * (metrics->'rowsRead'->>'mean')::DECIMAL)),
               round(sum(calls * (metrics->'bytesRead'->>'mean')::DECIMAL)),
               round(sum(calls * (metrics->'svcLat'->>'mean')::DECIMAL) * 1000, 3)
          FROM reads
    """)

    async with asyncio.timeout(10):
        while True:
            async with engine.connect() as connection:
                result = await connection.execute(
                    statement, {"application": application}
                )
                count, returned, rows, size, latency = result.one()

            if count is not None and count >= pages:
                assert count == pages, "Unexpected statements in inventory statistics"
                return Reads(
                    pages=pages,
                    returned=int(returned),
                    kv_rows=int(rows),
                    kv_bytes=int(size),
                    select_ms=float(latency),
                )

            await asyncio.sleep(0.1)
