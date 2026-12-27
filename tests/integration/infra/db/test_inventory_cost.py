import json
import os
from dataclasses import asdict, replace
from pathlib import Path
from time import perf_counter

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.bootstrap.ioc.container import create_container
from src.domain.event_store.base import EventStore
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.event_store import (
    DomainEventModel,
    EventSequenceEntryModel,
    EventSequenceModel,
)
from tests.factories.block_history import timestamp
from tests.factories.inventory_cost.history import (
    Comparison,
    comparisons,
    extend,
    prepare_history,
)
from tests.factories.inventory_cost.metrics import read_statistics
from tests.factories.inventory_cost.refresh import RefreshMode, measure_refresh
from tests.factories.inventory_cost.worker import launch
from tests.factories.inventory_cost.writer import HistoryWriter, summarize
from tests.factories.paged_inventory import export_inventory
from tests.fixtures.changefeed import InventoryStand
from tests.ioc.database import engine_provider

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_INVENTORY_COST") != "1" or bool(os.getenv("TEST_COCKROACH_URL")),
    reason="Local inventory measurement with temporary databases only",
)


@pytest.mark.parametrize(
    ("payload", "sizes"),
    [(256, (16, 32, 64)), (8192, (32,))],
)
async def test_inventory_cost(
    inventory_stand: InventoryStand,
    tmp_path: Path,
    payload: int,
    sizes: tuple[int, ...],
) -> None:
    engine = inventory_stand.engine
    history = await prepare_history(engine, streams=64, depth=32, payload=payload)

    plans = {
        size: await comparisons(engine, history, size, tmp_path / str(size))
        for size in sizes
    }

    if payload == 8192:
        wide = next(case for case in plans[32] if case.scenario == "full")
        plans[32].extend(replace(wide, page_size=n) for n in (256, 1024))

    for iteration in range(3):
        shift = iteration % len(sizes)
        for size in sizes[shift:] + sizes[:shift]:
            cases = plans[size]
            ordered = cases[iteration:] + cases[:iteration]
            if iteration % 2:
                ordered.reverse()

            for case in ordered:
                if case.scenario == "composite" and (size != 32 or payload != 256):
                    continue

                await report(
                    inventory_stand,
                    case,
                    size=size,
                    payload=payload,
                    iteration=iteration,
                )


async def test_writer_during_inventory(
    inventory_stand: InventoryStand,
    tmp_path: Path,
) -> None:
    engine = inventory_stand.engine
    history = await prepare_history(engine, streams=64, depth=32, payload=256)

    cases = await comparisons(engine, history, 32, tmp_path / "blocks")
    selected = [
        case for case in cases if case.scenario in ("spread", "full", "composite")
    ]
    tail = select(EventSequenceModel.last_position)

    async with create_container(engine_provider(engine)) as app, app() as request:
        session = await request.get(AsyncSession)
        async with session.begin():
            position = (await session.execute(tail)).scalar_one()

        writer = HistoryWriter(
            session=session,
            store=await request.get(EventStore),
            retry=TransactionRetry(),
        )
        for _ in range(10):
            await writer.write()

        for iteration in range(3):
            for case in selected[iteration:] + selected[:iteration]:
                with launch(engine, inventory_stand.archive, case) as pending:
                    commits = await writer.record_until(pending.done)
                    sample = await pending

                during = summarize(commits, sample.start, sample.finish)
                start = perf_counter()
                finish = start + during.seconds
                control = await writer.record_until(lambda: perf_counter() >= finish)
                alone = summarize(control, start, finish)

                reads = await read_statistics(engine, sample.application, sample.pages)
                assert reads.returned == case.returned

                print(
                    json.dumps(
                        dict(
                            mode=case.scenario,
                            iteration=iteration,
                            alone=asdict(alone),
                            during=asdict(during),
                            **asdict(reads),
                        )
                    ),
                    flush=True,
                )

        async with session.begin():
            expected = position + writer.committed
            assert (await session.execute(tail)).scalar_one() == expected
            for table in (DomainEventModel, EventSequenceEntryModel):
                assert (
                    await session.scalar(select(func.count()).select_from(table))
                    == expected
                )


@pytest.mark.parametrize(
    ("streams", "sequences"), [(64, 2), (64, 8), (64, 64), (512, 64)]
)
async def test_inventory_scan_cost(
    inventory_stand: InventoryStand,
    tmp_path: Path,
    streams: int,
    sequences: int,
) -> None:
    engine = inventory_stand.engine
    history = await prepare_history(
        engine, streams=streams, depth=32, payload=256, sequences=sequences
    )
    cases = await comparisons(engine, history, 32, tmp_path / "blocks")
    spread = next(case for case in cases if case.scenario == "spread")
    full = next(case for case in cases if case.scenario == "full")

    if streams > 64:
        cases = [
            spread,
            full,
            replace(full, page_size=256),
            replace(full, page_size=1024),
        ]
    else:
        composite = next(case for case in cases if case.scenario == "composite")
        cases = [
            spread,
            replace(spread, scenario="spread_composite", ordered_scan=False),
            full,
            composite,
        ]

    for iteration in range(3 if streams > 64 else 1):
        for case in cases[iteration:] + cases[:iteration]:
            await report(
                inventory_stand,
                case,
                streams=streams,
                sequences=sequences,
                iteration=iteration,
            )


@pytest.mark.parametrize(("streams", "sequences"), [(64, 1), (512, 64)])
async def test_empty_refresh_cost(
    inventory_stand: InventoryStand,
    tmp_path: Path,
    streams: int,
    sequences: int,
) -> None:
    engine = inventory_stand.engine
    history = await prepare_history(
        engine, streams=streams, depth=32, payload=256, sequences=sequences
    )
    source = await export_inventory(
        engine, history.spread, tmp_path / "source", page_size=256
    )
    idle = replace(source, cut=await timestamp(engine))

    async with engine.begin() as connection:
        await extend(
            connection, "CASE WHEN stream_key = '1' THEN 1 ELSE 0 END", 256, sequences
        )

    changed = await export_inventory(
        engine, await timestamp(engine), tmp_path / "changed", page_size=256
    )
    modes: list[RefreshMode] = ["baseline", "cold", "warm"]

    for iteration in range(3):
        for scenario, expected in (("idle", idle), ("append", changed)):
            samples = {}
            for mode in modes[iteration:] + modes[:iteration]:
                result = await measure_refresh(
                    engine,
                    inventory_stand.archive,
                    source,
                    history.idle,
                    expected,
                    mode,
                )
                samples[mode] = result
                print(
                    json.dumps(
                        dict(
                            scenario=scenario,
                            mode=mode,
                            streams=streams,
                            sequences=sequences,
                            iteration=iteration,
                            **asdict(result),
                        )
                    ),
                    flush=True,
                )

            assert (
                samples["warm"].selects
                == samples["cold"].selects
                == samples["baseline"].selects
            )
            if scenario == "idle":
                assert (
                    samples["warm"].traffic.downloaded
                    < samples["cold"].traffic.downloaded
                )
                assert (
                    samples["cold"].traffic.uploaded
                    < samples["baseline"].traffic.uploaded
                )
            else:
                assert samples["warm"].traffic == samples["baseline"].traffic


async def report(
    stand: InventoryStand,
    case: Comparison,
    **dimensions: int,
) -> None:
    with launch(stand.engine, stand.archive, case) as pending:
        sample = await pending

    reads = await read_statistics(stand.engine, sample.application, sample.pages)
    assert reads.returned == case.returned

    print(
        json.dumps(
            dict(
                **dimensions,
                mode=case.scenario,
                page_size=case.page_size,
                **asdict(reads),
                **asdict(sample.traffic),
                total_ms=round((sample.finish - sample.start) * 1000, 3),
                build_ms=round(sample.build_ms, 3),
                rss_peak=sample.rss_peak,
                rss_before=sample.rss_before,
            )
        ),
        flush=True,
    )
