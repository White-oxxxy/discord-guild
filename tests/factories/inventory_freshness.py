import asyncio
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import timedelta
from decimal import Decimal
from enum import StrEnum

from httpx2 import AsyncClient, HTTPError
from msgspec import DecodeError
from prometheus_client.core import GaugeMetricFamily, Metric
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.factories.block_history import timestamp
from tests.factories.inventory_checkpoint import (
    Checkpoint,
    InvalidCheckpoint,
    read_checkpoint,
    valid_cut,
)


class VerificationStatus(StrEnum):
    UNVERIFIED = "unverified"
    FRESH = "fresh"
    DUE = "due"
    OVERDUE = "overdue"
    UNAVAILABLE = "unavailable"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class VerificationSnapshot:
    status: VerificationStatus
    measured_at: Decimal | None = None
    cut: Decimal | None = None
    last_full_cut: Decimal | None = None
    age_ns: int | None = None


def nanoseconds(duration: timedelta) -> int:
    return (duration // timedelta(microseconds=1)) * 1000


def assess(
    pointer: Checkpoint,
    now: Decimal,
    *,
    interval: timedelta,
    max_age: timedelta,
) -> VerificationSnapshot:
    if not timedelta() < interval <= max_age:
        raise InvalidCheckpoint("Invalid verification interval")

    if not valid_cut(now) or now < pointer.cut:
        return VerificationSnapshot(status=VerificationStatus.UNAVAILABLE)

    full = pointer.last_full_cut
    if full is None:
        return VerificationSnapshot(
            status=VerificationStatus.UNVERIFIED,
            measured_at=now,
            cut=pointer.cut,
        )

    age_ns = int(now) - int(full)
    if age_ns >= nanoseconds(max_age):
        status = VerificationStatus.OVERDUE
    elif age_ns >= nanoseconds(interval):
        status = VerificationStatus.DUE
    else:
        status = VerificationStatus.FRESH

    return VerificationSnapshot(
        status=status,
        measured_at=now,
        cut=pointer.cut,
        last_full_cut=full,
        age_ns=age_ns,
    )


@dataclass(
    slots=True,
    kw_only=True,
)
class InventoryMonitor:
    engine: AsyncEngine
    client: AsyncClient
    checkpoint: str
    interval: timedelta
    max_age: timedelta
    timeout: timedelta
    snapshot: VerificationSnapshot | None = field(default=None, init=False)

    async def read(self) -> VerificationSnapshot:
        if self.timeout <= timedelta():
            raise InvalidCheckpoint("Invalid verification timeout")

        try:
            async with asyncio.timeout(self.timeout.total_seconds()):
                pointer, _ = await read_checkpoint(self.client, self.checkpoint)
                now = await timestamp(self.engine)
        except (HTTPError, SQLAlchemyError, OSError, DecodeError, InvalidCheckpoint):
            result = VerificationSnapshot(status=VerificationStatus.UNAVAILABLE)
        else:
            result = assess(pointer, now, interval=self.interval, max_age=self.max_age)

        self.snapshot = result
        return result


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
    eq=False,
)
class VerificationCollector:
    monitor: InventoryMonitor

    def collect(self) -> Iterator[Metric]:
        snapshot = self.monitor.snapshot
        prefix = "discord_guild_inventory_"
        status = snapshot.status if snapshot else VerificationStatus.UNAVAILABLE
        states = GaugeMetricFamily(
            prefix + "verification_status",
            "Status of the last full verification at probe time",
            labels=["status"],
        )
        for choice in VerificationStatus:
            states.add_metric([choice.value], int(status == choice))

        yield states

        if snapshot is None or snapshot.measured_at is None:
            return

        yield GaugeMetricFamily(
            prefix + "probe_timestamp_seconds",
            "Database time of the last successful inventory probe",
            value=int(snapshot.measured_at) / 1_000_000_000,
        )

        if snapshot.last_full_cut is not None:
            yield GaugeMetricFamily(
                prefix + "last_full_cut_timestamp_seconds",
                "Database snapshot time of the last successful full verification",
                value=int(snapshot.last_full_cut) / 1_000_000_000,
            )
