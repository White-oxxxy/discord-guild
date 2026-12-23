from dataclasses import dataclass, field
from pathlib import Path
from time import monotonic
from uuid import UUID

import pytest
from asyncpg import Connection
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine


def configure_commands(
    path: Path, *, pool_size: int = 2, max_overflow: int = 1
) -> None:
    defaults = Path("config/config.toml").read_text()
    sections = (
        defaults[: defaults.index("[cockroach]")]
        + defaults[defaults.index("[scheduler]") :]
    )

    with path.open("a") as config:
        config.write(f"pool_size = {pool_size}\nmax_overflow = {max_overflow}\n")
        config.write(sections)


async def ping(engine: AsyncEngine) -> int:
    async with engine.connect() as connection:
        return (await connection.execute(text("SELECT 1"))).scalar_one()


@dataclass(
    slots=True,
    kw_only=True,
)
class SetupTrace:
    both: bool = True
    blocked_id: UUID | None = None
    durations: list[float] = field(default_factory=list)
    attempts: list[Connection] = field(default_factory=list)

    def attach(self, monkeypatch: pytest.MonkeyPatch) -> None:
        fetch = Connection.fetchval

        async def traced(
            connection: Connection,
            query: str,
            *args: object,
            column: int = 0,
            timeout: float | None = None,
        ) -> object:
            setup = (
                query == "SELECT $1::inbox_message_status, $2::outbox_message_status"
            )
            if setup:
                assert args == ("PENDING", "PENDING")
                assert timeout == 2
                self.attempts.append(connection)

                if not self.both:
                    query = "SELECT $1::inbox_message_status"
                    args = ("PENDING",)

                if self.blocked_id is not None:
                    query += (
                        f" FROM inbox_deliveries WHERE id=${len(args) + 1} FOR UPDATE"
                    )
                    args = (*args, self.blocked_id)

            start = monotonic()
            result = await fetch(
                connection, query, *args, column=column, timeout=timeout
            )
            if setup:
                self.durations.append(monotonic() - start)

            return result

        monkeypatch.setattr(Connection, "fetchval", traced)
