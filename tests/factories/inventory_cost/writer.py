import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from math import ceil
from time import perf_counter

from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.event_store.base import EventStore
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.member.base import MemberKey
from src.domain.values.user import UserDiscordIdValue
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.policies.stream import StreamKeyPolicy
from tests.factories.member_history import make_discovery


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Commit:
    start: float
    finish: float
    retries: int


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Throughput:
    commits: int
    seconds: float
    per_second: float
    p50_ms: float
    p95_ms: float
    retries: int


def summarize(commits: list[Commit], start: float, finish: float) -> Throughput:
    completed = [item for item in commits if start < item.finish <= finish]
    latencies = sorted(
        (item.finish - item.start) * 1000
        for item in commits
        if start <= item.start < finish
    )
    assert completed and latencies, "Export too short to sample concurrent writes"

    return Throughput(
        commits=len(completed),
        seconds=finish - start,
        per_second=len(completed) / (finish - start),
        p50_ms=latencies[ceil(len(latencies) * 0.50) - 1],
        p95_ms=latencies[ceil(len(latencies) * 0.95) - 1],
        retries=sum(item.retries for item in completed),
    )


@dataclass(
    slots=True,
    kw_only=True,
)
class HistoryWriter:
    session: AsyncSession
    store: EventStore
    retry: TransactionRetry
    committed: int = 0

    async def write(self) -> Commit:
        event = make_discovery(
            MemberKey(
                guild_id=GuildDiscordIdValue("11"),
                user_id=UserDiscordIdValue(str(self.committed + 1000)),
            )
        )
        attempts = 0

        async def commit() -> None:
            nonlocal attempts
            attempts += 1
            async with self.session.begin():
                event.aggregate_id = await self.store.get_or_create_stream(
                    StreamKeyPolicy.for_event(event)
                )
                await self.store.save(
                    [event], expected_version=AggregateVersion.initial()
                )

        start = perf_counter()
        await self.retry.run(commit)
        self.committed += 1

        return Commit(start=start, finish=perf_counter(), retries=attempts - 1)

    async def record_until(self, done: Callable[[], bool]) -> list[Commit]:
        commits = []
        async with asyncio.timeout(30):
            while not done():
                commits.append(await self.write())

        return commits
