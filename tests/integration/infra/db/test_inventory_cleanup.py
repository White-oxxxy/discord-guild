import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from pathlib import Path
from uuid import uuid4

import pytest
from httpx2 import AsyncClient, HTTPStatusError, ReadTimeout, Request, Response

from tests.factories.changefeed import object_keys
from tests.factories.inventory_checkpoint import (
    InvalidCheckpoint,
    inventory_directory,
    read_checkpoint,
)
from tests.factories.inventory_cleanup import (
    CleanupResult,
    CleanupStatus,
    collect_inventory,
)
from tests.factories.s3_inventory import inventory, publish, restore_inventory, storage

GRACE = timedelta(hours=1)
START = datetime(2026, 12, 27, tzinfo=UTC)


async def collect(client: AsyncClient, checkpoint: str, now: datetime) -> CleanupResult:
    async def set_time(response: Response) -> None:
        if str(response.request.url) == checkpoint:
            response.headers["date"] = format_datetime(now, usegmt=True)

    client.event_hooks["response"].append(set_time)
    try:
        return await collect_inventory(client, checkpoint, grace=GRACE, page_size=1)
    finally:
        client.event_hooks["response"].remove(set_time)


async def test_reader_and_delayed_commit_during_cleanup(
    inventory_archive: tuple[str, str], tmp_path: Path
) -> None:
    endpoint, checkpoint = inventory_archive
    first = inventory(tmp_path / "first", 1)
    second = inventory(tmp_path / "second", 2)
    third = inventory(tmp_path / "third", 3)
    reading = asyncio.Event()
    uploading = asyncio.Event()
    resume_read = asyncio.Event()
    resume_write = asyncio.Event()

    async def pause_reader(response: Response) -> None:
        if str(response.request.url) == checkpoint:
            reading.set()
            await resume_read.wait()

    async def pause_writer(request: Request) -> None:
        if request.method == "PUT" and str(request.url) == checkpoint:
            uploading.set()
            await resume_write.wait()

    async with (
        asyncio.timeout(30),
        storage(endpoint) as reader,
        storage(endpoint) as writer,
        storage(endpoint) as client,
        asyncio.TaskGroup() as tasks,
    ):
        reader.event_hooks["response"].append(pause_reader)
        writer.event_hooks["request"].append(pause_writer)
        await publish(client, first, checkpoint, initialize=True)
        target = tmp_path / "original"
        read = tasks.create_task(restore_inventory(reader, checkpoint, target))
        await reading.wait()

        await publish(client, second, checkpoint)
        write = tasks.create_task(publish(writer, third, checkpoint))
        await uploading.wait()
        before = set(await object_keys(client))
        assert len(before) == 6

        sealed = await collect(client, checkpoint, START)
        assert sealed.status == CleanupStatus.SEALED
        waiting = await collect(client, checkpoint, START + GRACE)
        assert waiting.status == CleanupStatus.WAITING
        assert set(await object_keys(client)) == before

        resume_read.set()
        assert await read == replace(first, directory=target)

        result = await collect(client, checkpoint, START + 2 * GRACE)
        assert result == CleanupResult(status=CleanupStatus.COMPLETED, deleted=4)
        kept = set(await object_keys(client))
        assert len(kept) == 2

        current = await restore_inventory(client, checkpoint, tmp_path / "current")
        assert current.cut == second.cut
        resume_write.set()
        await write

        retry = set(await object_keys(client)) - kept
        assert len(retry) == 2
        assert retry.isdisjoint(before)
        final = await restore_inventory(client, checkpoint, tmp_path / "final")
        assert final == replace(third, directory=tmp_path / "final")


async def test_upload_resumes_after_partial_generation_was_deleted(
    inventory_archive: tuple[str, str], tmp_path: Path
) -> None:
    endpoint, checkpoint = inventory_archive
    paused = asyncio.Event()
    resume = asyncio.Event()

    async def pause_after_heads(response: Response) -> None:
        if response.request.url.path.endswith("/heads"):
            paused.set()
            await resume.wait()

    async with (
        asyncio.timeout(30),
        storage(endpoint) as writer,
        storage(endpoint) as client,
        asyncio.TaskGroup() as tasks,
    ):
        await publish(
            client, inventory(tmp_path / "initial", 1), checkpoint, initialize=True
        )
        source = inventory(tmp_path / "source", 2)
        writer.event_hooks["response"].append(pause_after_heads)
        job = tasks.create_task(publish(writer, source, checkpoint))
        await paused.wait()
        assert len(await object_keys(client)) == 3

        await collect(client, checkpoint, START)
        assert (await collect(client, checkpoint, START + 2 * GRACE)).deleted == 1
        resume.set()
        await job
        assert len(await object_keys(client)) == 5

        assert (await collect(client, checkpoint, START + 4 * GRACE)).deleted == 1
        assert (await collect(client, checkpoint, START + 6 * GRACE)).deleted == 2
        assert len(await object_keys(client)) == 2
        restored = await restore_inventory(client, checkpoint, tmp_path / "result")
        assert restored == replace(source, directory=tmp_path / "result")


async def test_restart_after_lost_seal_and_delete_responses(
    inventory_archive: tuple[str, str], tmp_path: Path
) -> None:
    endpoint, checkpoint = inventory_archive
    other = checkpoint.replace("latest.json", "other.json")
    first = inventory(tmp_path / "first", 1)
    second = inventory(tmp_path / "second", 2)

    async def lose_ack(response: Response) -> None:
        if response.request.method in ("PUT", "DELETE"):
            response.raise_for_status()
            raise ReadTimeout("Lost acknowledgement")

    async with storage(endpoint) as client:
        await publish(client, first, checkpoint, initialize=True)
        old, _ = await read_checkpoint(client, checkpoint)
        unknown = f"{inventory_directory(old)}/extra"
        (await client.put(unknown, content=b"unmanaged")).raise_for_status()
        await publish(client, second, checkpoint)
        await publish(client, first, other, initialize=True)
        original = set(await object_keys(client))
        assert len(original) == 7

        client.event_hooks["response"].append(lose_ack)
        with pytest.raises(ReadTimeout):
            await collect(client, checkpoint, START)

    async with storage(endpoint) as client:
        sealed, _ = await read_checkpoint(client, checkpoint)
        assert sealed.cleanup and sealed.cleanup.delete_after is None
        restart = START + 2 * GRACE
        result = await collect(client, checkpoint, restart)
        assert result.status == CleanupStatus.SEALED
        assert set(await object_keys(client)) == original
        assert (
            await collect(client, checkpoint, restart + GRACE)
        ).status == CleanupStatus.WAITING

        client.event_hooks["response"].append(lose_ack)
        with pytest.raises(ReadTimeout):
            await collect(client, checkpoint, restart + 2 * GRACE)

    async with storage(endpoint) as client:
        assert len(await object_keys(client)) == 6
        completed = await collect(client, checkpoint, restart + 2 * GRACE)
        assert completed == CleanupResult(status=CleanupStatus.COMPLETED, deleted=1)
        assert set(await object_keys(client)) == original - {
            f"{inventory_directory(old)}/heads",
            f"{inventory_directory(old)}/blocks",
        }

        restored = await restore_inventory(client, other, tmp_path / "other")
        assert restored == replace(first, directory=tmp_path / "other")


async def test_writer_wins_race_to_seal(
    inventory_archive: tuple[str, str], tmp_path: Path
) -> None:
    endpoint, checkpoint = inventory_archive
    waiting = asyncio.Event()
    release = asyncio.Event()

    async def pause(request: Request) -> None:
        if request.method == "PUT":
            waiting.set()
            await release.wait()

    async with (
        asyncio.timeout(30),
        storage(endpoint) as writer,
        storage(endpoint) as collector,
        asyncio.TaskGroup() as tasks,
    ):
        await publish(
            writer, inventory(tmp_path / "one", 1), checkpoint, initialize=True
        )
        collector.event_hooks["request"].append(pause)
        job = tasks.create_task(collect(collector, checkpoint, START))
        await waiting.wait()
        await publish(writer, inventory(tmp_path / "two", 2), checkpoint)
        release.set()
        assert await job == CleanupResult(status=CleanupStatus.CONFLICT)
        current, _ = await read_checkpoint(writer, checkpoint)
        assert current.cut == 2 and current.cleanup is None
        assert len(await object_keys(writer)) == 4


async def test_cleanup_refuses_damaged_inventory_and_missing_checkpoint(
    inventory_archive: tuple[str, str], tmp_path: Path
) -> None:
    endpoint, checkpoint = inventory_archive
    async with storage(endpoint) as client:
        await publish(
            client, inventory(tmp_path / "one", 1), checkpoint, initialize=True
        )
        await publish(client, inventory(tmp_path / "two", 2), checkpoint)
        await collect(client, checkpoint, START)
        pointer, _ = await read_checkpoint(client, checkpoint)
        key = f"{inventory_directory(pointer)}/blocks"
        (await client.put(key, content=b"broken")).raise_for_status()
        original = set(await object_keys(client))

        with pytest.raises(AssertionError, match="Remote inventory damaged"):
            await collect(client, checkpoint, START + 2 * GRACE)

        assert set(await object_keys(client)) == original
        (await client.delete(checkpoint)).raise_for_status()

        with pytest.raises(HTTPStatusError) as error:
            await collect(client, checkpoint, START + 2 * GRACE)

        assert error.value.response.status_code == 404
        assert set(await object_keys(client)) == original


async def test_reader_of_protected_generation_survives_sweep(
    inventory_archive: tuple[str, str], tmp_path: Path
) -> None:
    endpoint, checkpoint = inventory_archive
    paused = asyncio.Event()
    release = asyncio.Event()

    async def pause_before_blocks(request: Request) -> None:
        if request.url.path.endswith("/blocks"):
            paused.set()
            await release.wait()

    async with (
        asyncio.timeout(30),
        storage(endpoint) as client,
        storage(endpoint) as reader,
        asyncio.TaskGroup() as tasks,
    ):
        await publish(
            client, inventory(tmp_path / "obsolete", 1), checkpoint, initialize=True
        )
        pinned = inventory(tmp_path / "pinned", 2)
        await publish(client, pinned, checkpoint)
        await collect(client, checkpoint, START)

        reader.event_hooks["request"].append(pause_before_blocks)
        target = tmp_path / "snapshot"
        job = tasks.create_task(restore_inventory(reader, checkpoint, target))
        await paused.wait()

        await publish(client, inventory(tmp_path / "latest", 3), checkpoint)
        assert (await collect(client, checkpoint, START + 2 * GRACE)).deleted == 2
        release.set()
        assert await job == replace(pinned, directory=target)
        assert (await collect(client, checkpoint, START + 4 * GRACE)).deleted == 2


async def test_sweep_preserves_revision_after_return_to_original_block_size(
    inventory_archive: tuple[str, str], tmp_path: Path
) -> None:
    endpoint, checkpoint = inventory_archive
    initial = inventory(tmp_path / "initial", 1)
    resized = replace(inventory(tmp_path / "resized", 2), size=64, layout_revision=1)
    latest = replace(inventory(tmp_path / "latest", 3), layout_revision=2)

    async with storage(endpoint) as client:
        await publish(client, initial, checkpoint, initialize=True)
        await publish(client, resized, checkpoint)
        await collect(client, checkpoint, START)
        await publish(client, latest, checkpoint)
        confirmed, _ = await read_checkpoint(client, checkpoint)

        first = await collect(client, checkpoint, START + 2 * GRACE)
        assert first.deleted == 2
        assert len(await object_keys(client)) == 4

        second = await collect(client, checkpoint, START + 4 * GRACE)
        assert second.deleted == 2
        assert len(await object_keys(client)) == 2

        final, _ = await read_checkpoint(client, checkpoint)
        assert final == replace(confirmed, cleanup=final.cleanup)
        assert (final.format_version, final.size, final.layout_revision) == (2, 32, 2)
        result = await restore_inventory(client, checkpoint, tmp_path / "restored")
        assert result == replace(latest, directory=result.directory)


async def test_legacy_inventory_can_be_read_but_not_swept(
    inventory_archive: tuple[str, str], tmp_path: Path
) -> None:
    endpoint, checkpoint = inventory_archive
    generation = uuid4()
    source = inventory(tmp_path / "initial", 1)
    legacy = {
        "generation": str(generation),
        "cut": str(source.cut),
        "size": source.size,
        "heads": source.heads,
        "blocks": source.blocks,
    }

    async with storage(endpoint) as client:
        for name in ("heads", "blocks"):
            (
                await client.put(f"inventory/{generation}/{name}", content=b"1")
            ).raise_for_status()
        (await client.put(checkpoint, json=legacy)).raise_for_status()

        target = tmp_path / "original"
        restored = await restore_inventory(client, checkpoint, target)
        assert restored == replace(source, directory=target)

        with pytest.raises(InvalidCheckpoint, match="Legacy inventory"):
            await collect(client, checkpoint, START)

        await publish(client, inventory(tmp_path / "new", 2), checkpoint)
        await collect(client, checkpoint, START)
        assert (await collect(client, checkpoint, START + 2 * GRACE)).deleted == 0
        assert len(await object_keys(client)) == 4


async def test_expired_reader_never_mixes_two_generations(
    inventory_archive: tuple[str, str], tmp_path: Path
) -> None:
    endpoint, checkpoint = inventory_archive
    source = inventory(tmp_path / "old", 1)
    latest = inventory(tmp_path / "new", 2)
    target = tmp_path / "snapshot"

    async with storage(endpoint) as reader, storage(endpoint) as writer:
        await publish(writer, source, checkpoint, initialize=True)

        async def retire_before_blocks(request: Request) -> None:
            if request.url.path.endswith("/blocks"):
                await publish(writer, latest, checkpoint)
                await collect(writer, checkpoint, START)
                result = await collect(writer, checkpoint, START + 2 * GRACE)
                assert result.deleted == 2

        reader.event_hooks["request"].append(retire_before_blocks)
        existing = set(tmp_path.iterdir())
        with pytest.raises(HTTPStatusError) as error:
            await restore_inventory(reader, checkpoint, target)

        assert error.value.response.status_code == 404
        assert set(tmp_path.iterdir()) == existing

    async with storage(endpoint) as fresh:
        restored = await restore_inventory(fresh, checkpoint, target)
        assert restored == replace(latest, directory=target)
        for name in ("heads", "blocks"):
            assert (target / name).read_bytes() == b"2"


async def test_stalled_collector_cannot_reopen_a_closed_epoch(
    inventory_archive: tuple[str, str], tmp_path: Path
) -> None:
    endpoint, checkpoint = inventory_archive
    latest = inventory(tmp_path / "latest", 3)
    now = START + 2 * GRACE

    async with storage(endpoint) as slow, storage(endpoint) as fast:
        await publish(fast, inventory(tmp_path / "old", 1), checkpoint, initialize=True)
        await publish(fast, inventory(tmp_path / "active", 2), checkpoint)
        await collect(fast, checkpoint, START)

        async def overtake(response: Response) -> None:
            if response.request.method == "DELETE":
                assert (await collect(fast, checkpoint, now)).deleted == 1
                await publish(fast, latest, checkpoint)

        slow.event_hooks["response"].append(overtake)
        result = await collect(slow, checkpoint, now)
        assert result == CleanupResult(status=CleanupStatus.CONFLICT, deleted=1)
        pointer, _ = await read_checkpoint(fast, checkpoint)
        assert pointer.cleanup and pointer.cleanup.open_epoch == 2
        assert pointer.upload_epoch == 2

        restored = await restore_inventory(fast, checkpoint, tmp_path / "restored")
        assert restored == replace(latest, directory=tmp_path / "restored")


async def test_recovery_on_new_path_is_isolated_from_stale_cleanup(
    inventory_archive: tuple[str, str], tmp_path: Path
) -> None:
    endpoint, checkpoint = inventory_archive
    replacement = checkpoint.replace("latest.json", "restore/latest.json")
    latest = inventory(tmp_path / "latest", 3)

    async with storage(endpoint) as slow, storage(endpoint) as recovery:
        await publish(
            recovery, inventory(tmp_path / "old", 1), checkpoint, initialize=True
        )
        await publish(recovery, inventory(tmp_path / "active", 2), checkpoint)
        await collect(recovery, checkpoint, START)

        async def replace_lost_checkpoint(request: Request) -> None:
            if request.method == "DELETE":
                slow.event_hooks["request"].remove(replace_lost_checkpoint)
                (await recovery.delete(checkpoint)).raise_for_status()
                await publish(recovery, latest, replacement, initialize=True)

        slow.event_hooks["request"].append(replace_lost_checkpoint)
        with pytest.raises(HTTPStatusError) as error:
            await collect(slow, checkpoint, START + 2 * GRACE)

        assert error.value.response.status_code == 404
        assert (await recovery.get(checkpoint)).status_code == 404
        assert len(await object_keys(recovery)) == 4
        restored = await restore_inventory(recovery, replacement, tmp_path / "restored")
        assert restored == replace(latest, directory=tmp_path / "restored")
