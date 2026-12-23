import re
from dataclasses import dataclass, field
from time import monotonic, thread_time
from typing import Any

import pytest
from asyncpg import Connection
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine


@dataclass(
    slots=True,
    kw_only=True,
)
class StatementSample:
    statement: str
    seconds: float
    cpu: float
    types: float


@dataclass(
    slots=True,
    kw_only=True,
)
class CommandSqlTrace:
    lookups: list[tuple[str, list[str]]] = field(default_factory=list)
    samples: list[StatementSample] = field(default_factory=list)
    active: bool = False
    types: float = 0
    cpu: float = 0
    commit: float = 0

    def attach(self, engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch) -> None:
        dialect = engine.sync_engine.dialect
        commit = dialect.do_commit
        introspect = getattr(Connection, "_introspect_types")
        start = cpu = types = 0.0

        async def measured_types(*args: Any, **kwargs: Any) -> Any:
            begin = monotonic()
            try:
                result = await introspect(*args, **kwargs)
                names = sorted(row["name"] for row in result[0])
                self.lookups.append(("process" if self.active else "before", names))
                return result
            finally:
                if self.active:
                    self.types += monotonic() - begin

        def measured_commit(connection: Any) -> None:
            begin = monotonic()
            commit(connection)
            self.commit += monotonic() - begin

        monkeypatch.setattr(Connection, "_introspect_types", measured_types)
        monkeypatch.setattr(dialect, "do_commit", measured_commit)

        @event.listens_for(engine.sync_engine, "before_cursor_execute")
        def before(*args: object) -> None:
            nonlocal start, cpu, types
            if self.active:
                types = self.types
                cpu = thread_time()
                start = monotonic()

        @event.listens_for(engine.sync_engine, "after_cursor_execute")
        def after(
            _conn: object, _cursor: object, statement: str, *args: object
        ) -> None:
            if self.active:
                self.samples.append(
                    StatementSample(
                        statement=statement,
                        seconds=monotonic() - start,
                        cpu=thread_time() - cpu,
                        types=self.types - types,
                    )
                )

    def start(self) -> None:
        self.samples.clear()
        self.types = 0
        self.commit = 0
        self.active = True
        self.cpu = thread_time()

    def stop(self) -> None:
        self.cpu = thread_time() - self.cpu
        self.active = False

    def report(self) -> dict[str, object]:
        rows = []
        for sample in self.samples:
            verb = sample.statement.split()[0].upper()
            table = re.search(
                r'\b(?:FROM|INTO|UPDATE)\s+"?([\w.]+)', sample.statement, re.I
            )
            name = f"{verb} {table[1]}" if table else verb
            rows.append(
                (name, round(sample.seconds * 1000, 3), round(sample.types * 1000, 3))
            )

        return {
            "sql": rows,
            "lookups": self.lookups,
            "cpu_outside": round(
                (self.cpu - sum(s.cpu for s in self.samples)) * 1000, 3
            ),
            "driver_commit": round(self.commit * 1000, 3),
        }
