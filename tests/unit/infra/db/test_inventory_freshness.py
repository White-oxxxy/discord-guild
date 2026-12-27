import asyncio
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from unittest.mock import Mock, patch
from uuid import UUID

import pytest
from httpx2 import AsyncClient, ConnectError, MockTransport, Request, Response
from msgspec import json
from prometheus_client import CollectorRegistry
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.factories.inventory_checkpoint import (
    Checkpoint,
    InvalidCheckpoint,
    encode_checkpoint,
    inventory_scope,
    same_generation,
    validate_checkpoint,
)
from tests.factories.inventory_freshness import (
    InventoryMonitor,
    VerificationCollector,
    VerificationSnapshot,
    VerificationStatus,
    assess,
)

BASE = 1_798_723_234_353_432_730
FULL = Decimal(f"{BASE}.0000000001")
POINTER = Checkpoint(
    generation=UUID(int=1),
    cut=Decimal(f"{BASE}.0000000002"),
    size=32,
    heads="a" * 64,
    blocks="b" * 64,
    scope="c" * 64,
    last_full_cut=FULL,
)
INTERVAL = timedelta(seconds=1)
MAX_AGE = timedelta(seconds=2)


@pytest.mark.parametrize("version", [1, 2])
def test_old_receipt_has_no_proof_until_verified(version: int) -> None:
    pointer = replace(POINTER, format_version=version, layout_revision=version - 1)
    legacy = replace(pointer, last_full_cut=None)
    data = encode_checkpoint(legacy)
    assert b"last_full_cut" not in data

    loaded = json.decode(data, type=Checkpoint)
    validate_checkpoint(loaded, "c" * 64)
    assert same_generation(loaded, pointer)
    assert json.decode(encode_checkpoint(pointer), type=Checkpoint) == pointer
    assert assess(
        loaded, pointer.cut, interval=INTERVAL, max_age=MAX_AGE
    ) == VerificationSnapshot(
        status=VerificationStatus.UNVERIFIED, measured_at=pointer.cut, cut=pointer.cut
    )


@pytest.mark.parametrize(
    "full",
    [
        Decimal(0),
        Decimal(-1),
        Decimal("NaN"),
        Decimal("Infinity"),
        Decimal("1.00000000001"),
        Decimal(f"{BASE}.0000000003"),
        Decimal("1e1000"),
    ],
)
def test_invalid_full_cut_rejected_before_use(full: Decimal) -> None:
    with pytest.raises(InvalidCheckpoint, match="full verification cut"):
        validate_checkpoint(replace(POINTER, last_full_cut=full), "c" * 64)


def test_unscoped_checkpoint_cannot_attest_to_verification() -> None:
    with pytest.raises(InvalidCheckpoint, match="full verification cut"):
        validate_checkpoint(replace(POINTER, scope=None), "c" * 64)


@pytest.mark.parametrize(
    ("age", "status"),
    [
        (0, VerificationStatus.FRESH),
        (999_999_999, VerificationStatus.FRESH),
        (1_000_000_000, VerificationStatus.DUE),
        (1_999_999_999, VerificationStatus.DUE),
        (2_000_000_000, VerificationStatus.OVERDUE),
    ],
)
def test_age_uses_wall_nanoseconds_even_when_logical_counters_differ(
    age: int, status: VerificationStatus
) -> None:
    now = Decimal(f"{BASE + age}.0000000009")
    current = replace(POINTER, cut=now)
    result = assess(current, now, interval=INTERVAL, max_age=MAX_AGE)
    assert result.status == status
    assert result.age_ns == age
    assert result.last_full_cut == FULL


@pytest.mark.parametrize("now", [FULL, Decimal("NaN"), Decimal("Infinity")])
def test_invalid_or_earlier_database_clock_never_looks_fresh(now: Decimal) -> None:
    result = assess(POINTER, now, interval=INTERVAL, max_age=MAX_AGE)
    assert result == VerificationSnapshot(status=VerificationStatus.UNAVAILABLE)


@pytest.mark.parametrize("interval", [timedelta(0), -INTERVAL, MAX_AGE + INTERVAL])
def test_invalid_intervals_rejected(interval: timedelta) -> None:
    with pytest.raises(InvalidCheckpoint, match="interval"):
        assess(POINTER, POINTER.cut, interval=interval, max_age=MAX_AGE)


@pytest.mark.parametrize(
    "fault", ["missing", "malformed", "connection", "sql", "timeout"]
)
async def test_failed_probe_drops_success_and_exposes_only_fixed_series(
    fault: str,
) -> None:
    requests = []
    checkpoint = "https://archive.invalid/receipt"
    failed = False

    async def respond(request: Request) -> Response:
        requests.append((request.method, str(request.url)))
        if failed:
            if fault == "missing":
                return Response(404)
            if fault == "malformed":
                return Response(200, content=b"{")
            if fault == "connection":
                raise ConnectError("Offline")
            if fault == "timeout":
                await asyncio.Event().wait()

        pointer = replace(POINTER, scope=inventory_scope(client, checkpoint))
        return Response(200, content=encode_checkpoint(pointer))

    async with AsyncClient(transport=MockTransport(respond)) as client:
        monitor = InventoryMonitor(
            engine=Mock(spec=AsyncEngine),
            client=client,
            checkpoint=checkpoint,
            timeout=timedelta(milliseconds=100),
            interval=INTERVAL,
            max_age=MAX_AGE,
        )
        registry = CollectorRegistry()
        registry.register(VerificationCollector(monitor=monitor))

        prefix = "discord_guild_inventory_"
        status = prefix + "verification_status"
        measured = prefix + "probe_timestamp_seconds"
        checked = prefix + "last_full_cut_timestamp_seconds"
        sample = registry.get_sample_value
        assert sample(status, {"status": "unavailable"}) == 1
        assert sample(checked) is None

        with patch("tests.factories.inventory_freshness.timestamp") as clock:
            clock.return_value = POINTER.cut
            assert (await monitor.read()).status == VerificationStatus.FRESH
            assert sample(checked) == BASE / 1_000_000_000
            assert sample(measured) == BASE / 1_000_000_000
            assert sample(status, {"status": "fresh"}) == 1

            failed = True
            if fault == "sql":
                clock.side_effect = SQLAlchemyError()

            assert (await monitor.read()).status == VerificationStatus.UNAVAILABLE
            assert sample(checked) is None
            assert sample(measured) is None
            assert sample(status, {"status": "unavailable"}) == 1
            assert sample(status, {"status": "fresh"}) == 0

            failed = False
            clock.side_effect = None
            clock.return_value = Decimal(BASE + 2_000_000_000)
            assert (await monitor.read()).status == VerificationStatus.OVERDUE
            assert sample(status, {"status": "overdue"}) == 1
            assert sample(checked) == BASE / 1_000_000_000
            assert sample(measured) == (BASE + 2_000_000_000) / 1_000_000_000

        assert requests == [("GET", checkpoint)] * 3
        assert sum(len(metric.samples) for metric in registry.collect()) == 7


async def test_cancelled_probe_propagates_cancellation() -> None:
    async def cancel(request: Request) -> Response:
        raise asyncio.CancelledError

    async with AsyncClient(transport=MockTransport(cancel)) as client:
        monitor = InventoryMonitor(
            engine=Mock(spec=AsyncEngine),
            client=client,
            checkpoint="https://archive.invalid/receipt",
            timeout=INTERVAL,
            interval=INTERVAL,
            max_age=MAX_AGE,
        )
        with pytest.raises(asyncio.CancelledError):
            await monitor.read()

        assert monitor.snapshot is None
