import argparse
import asyncio
import os
import re

from sqlalchemy import make_url, text
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

MARKER = "discord-guild:pytest"
DATABASE_NAME = re.compile(
    r"test_(?:queue_)?[0-9a-f]{12}4[0-9a-f]{3}[89ab][0-9a-f]{15}"
)


async def mark_database(connection: AsyncConnection, name: str) -> None:
    await connection.exec_driver_sql(f"SET application_name = '{MARKER}:{name}'")
    await connection.exec_driver_sql(f"COMMENT ON DATABASE {name} IS '{MARKER}'")


async def databases(connection: AsyncConnection) -> dict[str, bool]:
    rows = await connection.execute(
        text("""
            SELECT database_name, EXISTS (
                SELECT 1 FROM [SHOW CLUSTER SESSIONS]
                WHERE application_name = :prefix || database_name
            ) AS active
            FROM [SHOW DATABASES WITH COMMENT]
            WHERE owner = current_user AND comment = :marker
              AND database_name != current_database()
            ORDER BY database_name
        """),
        {"marker": MARKER, "prefix": f"{MARKER}:"},
    )

    return {name: active for name, active in rows if DATABASE_NAME.fullmatch(name)}


async def run(database: str | None) -> None:
    value = os.getenv("TEST_COCKROACH_URL", "")

    if not value.startswith("cockroachdb+asyncpg://"):
        raise SystemExit("Set TEST_COCKROACH_URL to a CockroachDB asyncpg URL.")

    if database is not None and not DATABASE_NAME.fullmatch(database):
        raise SystemExit("Expected one exact Guild test database name.")

    url = make_url(value)
    engine = create_async_engine(url)

    try:
        async with engine.connect() as connection:
            available = await databases(connection)
            await connection.rollback()
            print(f"Cluster: {url.host}:{url.port or 26257}")

            if database is None:
                if not available:
                    print("No marked Guild test databases owned by this user.")

                for name, active in available.items():
                    print(name, "active" if active else "no pytest session visible")

                return

            if available.get(database) is not False:
                raise SystemExit("Database unavailable, unmarked or in use.")

            try:
                confirmed = input(f"Type {database} to drop it and all its data: ")
            except EOFError:
                raise SystemExit("Cancelled.") from None

            if confirmed != database:
                raise SystemExit("Cancelled.")

            async with connection.begin():
                if (await databases(connection)).get(database) is not False:
                    raise SystemExit("Database unavailable, unmarked or in use.")

                await connection.exec_driver_sql(f"DROP DATABASE {database} CASCADE")

            print(f"Dropped {database}")
    finally:
        await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--clean", metavar="DATABASE")
    args = parser.parse_args()

    try:
        asyncio.run(run(args.clean))
    except Exception as error:
        raise SystemExit(
            f"Test database operation failed ({type(error).__name__})."
        ) from None
