import asyncio
from dataclasses import replace
from decimal import Decimal
from unittest.mock import Mock, call, patch
from uuid import UUID

import pytest
from httpx2 import AsyncClient, MockTransport, Request, Response
from msgspec import json
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.factories.inventory_checkpoint import (
    Checkpoint,
    InvalidCheckpoint,
    InventoryOwnershipLost,
    encode_checkpoint,
    inventory_scope,
    require_writer,
    same_generation,
    validate_checkpoint,
)
from tests.factories.inventory_ownership import assign_writer
from tests.factories.inventory_refresh import InventoryRefresher, RefreshStatus
from tests.factories.inventory_writer import InventoryWriter, WriterStatus

OWNER = UUID(int=1)
ACTIVE = Checkpoint(
    generation=UUID(int=2),
    cut=Decimal(10),
    size=32,
    heads="a" * 64,
    blocks="b" * 64,
    scope="scope",
    format_version=3,
    last_full_cut=Decimal(9),
    writer_id=OWNER,
)


@pytest.mark.parametrize(
    "pointer",
    [
        replace(ACTIVE, writer_id=None),
        replace(ACTIVE, writer_id=UUID(int=0)),
        replace(ACTIVE, scope=None),
        replace(ACTIVE, format_version=1),
        replace(ACTIVE, format_version=2, layout_revision=1),
        replace(ACTIVE, format_version=4),
        replace(ACTIVE, size=64),
        replace(ACTIVE, layout_revision=-1),
    ],
)
def test_writer_is_required_only_for_the_coordinated_format(
    pointer: Checkpoint,
) -> None:
    with pytest.raises(InvalidCheckpoint):
        validate_checkpoint(pointer, "scope")


@pytest.mark.parametrize("layout", [0, 1, 2])
def test_writer_changes_invalidate_old_generation_handles(layout: int) -> None:
    original = replace(ACTIVE, layout_revision=layout, size=64 if layout == 1 else 32)
    validate_checkpoint(original, "scope")
    assert json.decode(encode_checkpoint(original), type=Checkpoint) == original

    other = replace(original, writer_id=UUID(int=3))
    assert not same_generation(original, other)
    with pytest.raises(InventoryOwnershipLost):
        require_writer(other, OWNER)


async def make_writer() -> InventoryWriter:
    with patch("tests.factories.inventory_writer.assign_writer", return_value=ACTIVE):
        return await InventoryWriter.start(
            engine=Mock(spec=AsyncEngine),
            client=Mock(spec=AsyncClient),
            checkpoint="latest.json",
            previous=UUID(int=3),
        )


async def test_requests_during_a_scan_collapse_into_one_follow_up() -> None:
    owner = await make_writer()
    started = asyncio.Event()
    release = asyncio.Event()

    async def pause(cut: Decimal, *, block_size: int, rebuild: bool) -> RefreshStatus:
        started.set()
        await release.wait()
        return RefreshStatus.ADVANCED

    with patch.object(InventoryRefresher, "refresh", side_effect=pause) as refresh:
        owner.request(Decimal(11))
        async with asyncio.TaskGroup() as tasks:
            first = tasks.create_task(owner.run_once())
            await asyncio.wait_for(started.wait(), timeout=1)
            for cut in range(12, 10_012):
                owner.request(Decimal(cut), rebuild=cut == 12)

            owner.request(Decimal(13))
            assert await owner.run_once() == WriterStatus.BUSY
            refresh.assert_awaited_once()
            release.set()

        assert first.result() == WriterStatus.VERIFIED
        assert await owner.run_once() == WriterStatus.VERIFIED
        assert await owner.run_once() == WriterStatus.IDLE

        owner.request(Decimal(12), rebuild=True)
        owner.request(Decimal(10_012))
        assert await owner.run_once() == WriterStatus.UPDATED
        assert refresh.await_args_list == [
            call(Decimal(11), block_size=32, rebuild=True),
            call(Decimal(10_011), block_size=32, rebuild=True),
            call(Decimal(10_012), block_size=32, rebuild=False),
        ]


async def test_full_request_at_incremental_cut_waits_for_next_allowed_cut() -> None:
    owner = await make_writer()
    with patch.object(InventoryRefresher, "refresh") as refresh:
        assert await owner.run_once() == WriterStatus.WAITING_FOR_CUT
        refresh.assert_not_awaited()

        owner.request(Decimal(11))
        assert await owner.run_once() == WriterStatus.VERIFIED
        owner.request(Decimal(12))
        assert await owner.run_once() == WriterStatus.UPDATED

        owner.request(Decimal(12), rebuild=True)
        owner.request(Decimal(10))
        assert await owner.run_once() == WriterStatus.WAITING_FOR_CUT
        assert refresh.await_count == 2

        owner.request(Decimal(13))
        assert await owner.run_once() == WriterStatus.VERIFIED
        refresh.assert_awaited_with(Decimal(13), block_size=32, rebuild=True)


@pytest.mark.parametrize("cut", [Decimal("NaN"), Decimal(0), Decimal("Infinity")])
async def test_bad_signal_does_not_replace_a_pending_cut(cut: Decimal) -> None:
    owner = await make_writer()
    owner.request(Decimal(11))

    with pytest.raises(InvalidCheckpoint, match="Invalid inventory cut"):
        owner.request(cut, rebuild=True)

    with patch.object(InventoryRefresher, "refresh") as refresh:
        assert await owner.run_once() == WriterStatus.VERIFIED
        refresh.assert_awaited_once_with(Decimal(11), block_size=32, rebuild=True)


@pytest.mark.parametrize("status", [409, 412])
async def test_assignment_attempts_are_bounded_and_keep_one_identity(
    status: int,
) -> None:
    checkpoint = "https://archive.invalid/latest.json"
    writes = []

    def respond(request: Request) -> Response:
        if request.method == "GET":
            pointer = replace(ACTIVE, scope=inventory_scope(client, checkpoint))
            return Response(
                200, content=encode_checkpoint(pointer), headers={"etag": '"initial"'}
            )

        assert request.headers["if-match"] == '"initial"'
        writes.append(json.decode(request.content, type=Checkpoint))
        return Response(status)

    async with AsyncClient(transport=MockTransport(respond)) as client:
        with pytest.raises(InvalidCheckpoint, match="retries exhausted"):
            await assign_writer(client, checkpoint, previous=OWNER)

    assert len(writes) == 4
    assert len(set(writes)) == 1
    assert writes[0].writer_id != OWNER


@pytest.mark.parametrize(
    "unknown",
    [
        replace(ACTIVE, cut=Decimal(12)),
        replace(ACTIVE, cut=Decimal(11), last_full_cut=Decimal(10)),
        replace(
            ACTIVE,
            cut=Decimal(11),
            last_full_cut=Decimal(11),
            size=64,
            layout_revision=1,
        ),
    ],
)
async def test_unexpected_progress_after_failure_cannot_confirm_work(
    unknown: Checkpoint,
) -> None:
    owner = await make_writer()
    owner.request(Decimal(11))

    with (
        patch.object(
            InventoryRefresher, "refresh", side_effect=TimeoutError
        ) as refresh,
        patch(
            "tests.factories.inventory_writer.read_checkpoint",
            return_value=(unknown, Response(200)),
        ),
    ):
        with pytest.raises(TimeoutError):
            await owner.run_once()

        with pytest.raises(InvalidCheckpoint, match="Unexpected writer progress"):
            await owner.run_once()

        refresh.assert_awaited_once()
