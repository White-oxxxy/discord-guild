import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic
from uuid import uuid4

import asyncpg
import pytest
from httpx2 import AsyncClient
from msgspec import json
from sqlalchemy import make_url, select
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from src.infra.db.models.base import BaseModel
from tests.factories.archive_cut.history.model import PinRequest
from tests.factories.archive_cut.history.pins import SnapshotPins
from tests.factories.archive_cut.history.reader import ArchiveHistory
from tests.factories.archive_cut.layout import page_count
from tests.factories.archive_cut.listing import archive_objects, wait_for_cut
from tests.factories.archive_cut.manifest import archive_prefix
from tests.factories.archive_cut.storage import ChangefeedJob, open_cuts
from tests.factories.block_history import timestamp
from tests.factories.changefeed import (
    TABLES,
    damaged_profile,
    download,
    manifest,
    object_keys,
    restore,
)
from tests.factories.event_store_inventory import capture, verify_inventory
from tests.factories.history_archive import pending, revise, verify_history
from tests.factories.history_ranges import history_ranges
from tests.factories.inventory_checkpoint import read_checkpoint
from tests.factories.inventory_cleanup import CleanupStatus
from tests.factories.inventory_failover.election import InventoryElection
from tests.factories.inventory_failover.timing import FailoverSettings
from tests.factories.inventory_interruption import interrupt_owner
from tests.factories.inventory_writer import WriterStatus
from tests.factories.observations import member_update
from tests.factories.paged_inventory import export_inventory
from tests.factories.s3_inventory import publish, restore_inventory
from tests.factories.stable_blocks import read_inventory
from tests.fixtures.archive_history import DAY, GRACE, LIFETIME, versioned_history
from tests.fixtures.changefeed import (
    ChangefeedStand,
    collect_archive,
    create_archive,
    enable_versioning,
)
from tests.ioc.database import engine_provider


async def test_changefeed_restores_member_history(
    changefeed_stand: ChangefeedStand,
    failover_settings: FailoverSettings,
    member_observed: GuildMemberObservedIntegrationEvent,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    url = make_url(changefeed_stand.database)
    config_path.write_text(
        f'[cockroach]\nhost="{url.host}"\nport={url.port}\nuser="root"\ndatabase="defaultdb"\n'
    )
    monkeypatch.setenv("CONFIG_PATH", str(config_path))
    monkeypatch.setenv("COCKROACH_PASSWORD", "")
    admin = await asyncpg.connect(
        url.set(drivername="postgresql").render_as_string(hide_password=False)
    )
    source = create_async_engine(url)
    target = create_async_engine(url.set(database="restored"))

    try:
        await admin.execute("SET CLUSTER SETTING kv.rangefeed.enabled = true")
        await admin.execute("CREATE DATABASE restored")

        async with source.begin() as connection:
            await connection.run_sync(BaseModel.metadata.create_all)

        async with target.begin() as connection:
            await connection.run_sync(
                BaseModel.metadata.create_all, tables=list(TABLES)
            )

        async with (
            AsyncClient(
                base_url=changefeed_stand.endpoint + "/",
                headers={"Authorization": "AWS testing:testing"},
                trust_env=False,
            ) as client,
            create_container(engine_provider(source)) as app,
            app() as request,
        ):
            (await client.put("")).raise_for_status()
            await enable_versioning(client)
            session = await request.get(AsyncSession)
            directory = await request.get(DirectoryObservationHandler)

            async with session.begin():
                await directory.handle(member_observed)

            tables = ", ".join(table.name for table in TABLES)
            generation = uuid4()
            prefix = archive_prefix(generation)
            sink = (
                f"s3://guildtest/{prefix}?AWS_ACCESS_KEY_ID=testing&AWS_SECRET_ACCESS_KEY=testing"
                "&AWS_ENDPOINT=http%3A%2F%2Farchive%3A5000&AWS_REGION=us-east-1&AWS_USE_PATH_STYLE=true"
            )
            job = await admin.fetchval(
                f"CREATE CHANGEFEED FOR TABLE {tables} INTO '{sink}' "
                "WITH updated, resolved='1s', min_checkpoint_frequency='1s'"
            )
            initial_cut = await admin.fetchval("SELECT cluster_logical_timestamp()")
            initial_marker = await wait_for_cut(client, initial_cut, generation)
            initial = [
                item.key
                async for item in archive_objects(client, generation)
                if item.key.endswith(".ndjson")
            ]
            assert initial

            location = ChangefeedJob(
                endpoint=changefeed_stand.endpoint,
                job_id=job,
                generation=generation,
            )
            history_endpoint, history_checkpoint = await create_archive(
                changefeed_stand.endpoint.rsplit("/", 1)[0]
            )
            async with open_cuts(
                source, history_endpoint, history_checkpoint, location
            ) as cuts:
                stand = await versioned_history(cuts)
                await cuts.confirm(
                    cut=initial_cut, marker=initial_marker, initialize=True
                )
                await stand.collector.run()
                pin_request = await stand.pins.prepare(
                    await stand.history.latest(), until=None
                )
                request_path = tmp_path / "restore-pin.json"
                request_path.write_bytes(json.encode(pin_request))
                await stand.pins.pin(pin_request)

            departure = replace(member_update(member_observed), action="remove")
            async with session.begin():
                await directory.handle(departure)

            await revise(request, departure)
            publications = await pending(request)
            changed_cut = await timestamp(source)
            idle_cut = await timestamp(source)
            cut = await timestamp(source)
            async with source.begin() as connection:
                await connection.exec_driver_sql(
                    f"SET TRANSACTION AS OF SYSTEM TIME {initial_cut}"
                )
                first = await read_inventory(connection, initial_cut)

            async with source.begin() as connection:
                await connection.exec_driver_sql(
                    f"SET TRANSACTION AS OF SYSTEM TIME {cut}"
                )
                delta = await read_inventory(connection, cut, first.heads)

            expected_blocks = first.hashes | delta.hashes
            streams, sequences = history_ranges(first.heads, delta.heads)
            assert len(streams) == 1
            assert list(sequences.values()) == [range(4, 14)]
            print(
                f"changed streams={len(streams)}/{len(delta.heads.streams)} new versions={sum(map(len, streams.values()))}"
            )

            baseline = await capture(source, initial_cut)
            witness = await capture(source, cut)
            assert baseline.tables != witness.tables
            marker = await wait_for_cut(client, cut, generation)
            await admin.execute(f"CANCEL JOB {job}")
            keys = [
                item.key
                async for item in archive_objects(client, generation)
                if item.key.endswith(".ndjson")
            ]
            assert set(initial) < set(keys)
            files = {key: await download(client, key) for key in keys}
            expected = manifest(files)
            async with open_cuts(
                source, history_endpoint, history_checkpoint, location
            ) as cuts:
                stand.clock.attach(cuts.archive)
                collector = replace(stand.collector, cuts=cuts)
                stand.clock.now += DAY
                await cuts.confirm(cut=cut, marker=marker, files=expected)
                await collector.run()
                stand.clock.now += DAY
                await collector.run()
                stand.clock.now += LIFETIME
                await collector.run()
                stand.clock.now += 2 * GRACE
                historical_sweep = await collector.run()
                assert historical_sweep.deleted > 0

            print(
                f"initial={len(initial)} files={len(files)} bytes={sum(map(len, files.values()))}"
            )

            for table in ("domain_events", "event_sequence_entries"):
                missing = next(key for key in initial if f"-{table}-" in key)
                (await client.delete(missing)).raise_for_status()
                remaining = await object_keys(client)
                assert missing not in remaining
                assert any(key.endswith(".RESOLVED") for key in remaining)
                incomplete = [(key, files[key]) for key in remaining if key in files]

                with pytest.raises(AssertionError, match="Incomplete archive"):
                    async with target.begin() as connection:
                        await restore(connection, incomplete, expected, cut)

                partial = manifest(dict(incomplete))
                with pytest.raises(AssertionError, match="Incomplete interval"):
                    async with target.begin() as connection:
                        await restore(connection, incomplete, partial, cut)

                (await client.put(missing, content=files[missing])).raise_for_status()
                files[missing] = await download(client, missing)

        endpoint, checkpoint = await create_archive(
            changefeed_stand.endpoint.rsplit("/", 1)[0]
        )
        first_inventory = await export_inventory(
            source, initial_cut, tmp_path / "initial"
        )

        sealed_at = datetime(2026, 12, 27, tzinfo=UTC)
        async with open_cuts(source, endpoint, checkpoint, location) as cuts:
            await publish(cuts.archive, first_inventory, checkpoint, initialize=True)
            assert await cuts.latest(initial_cut) is None
            await cuts.confirm(cut=changed_cut, marker=marker, files=expected)
            legacy = await cuts.pending(initial_cut)
            assert legacy and legacy.index and legacy.format_version == 2
            sealed = await collect_archive(cuts, sealed_at)
            assert sealed.status == CleanupStatus.SEALED

        await interrupt_owner(
            database=source.url,
            endpoint=endpoint,
            checkpoint=checkpoint,
            target=location,
            stop_after="blocks",
            folder=tmp_path,
            settings=failover_settings,
        )

        stopped = monotonic()
        async with open_cuts(source, endpoint, checkpoint, location) as cuts:
            archive = cuts.archive
            interrupted, _ = await read_checkpoint(archive, checkpoint)
            assert interrupted.format_version == 4
            assert interrupted.writer_id is not None
            assert interrupted.cut == initial_cut
            assert interrupted.last_full_cut is None

            candidate = InventoryElection(cuts=cuts, settings=failover_settings)
            async with asyncio.timeout(2 * failover_settings.silence_timeout + 5):
                while (writer := await candidate.poll()) is None:
                    await asyncio.sleep(failover_settings.poll_interval)

            assigned = monotonic()
            assert assigned - stopped >= failover_settings.silence_timeout
            assert writer.writer_id != interrupted.writer_id
            assert await writer.run_once() == WriterStatus.VERIFIED
            verified = monotonic()
            print(
                f"silence={failover_settings.silence_timeout}s "
                f"assigned={assigned - stopped:.3f}s "
                f"verified={verified - stopped:.3f}s "
                f"scan={verified - assigned:.3f}s"
            )
            active, _ = await read_checkpoint(archive, checkpoint)
            assert active.generation != interrupted.generation
            assert active.writer_id == writer.writer_id
            assert active.cut == active.last_full_cut == changed_cut

            writer.request(cut)
            assert await writer.run_once() == WriterStatus.IDLE
            current = active
            for pending_cut in (idle_cut, cut):
                await cuts.confirm(cut=pending_cut, marker=marker)
                assert await writer.run_once() == WriterStatus.UPDATED
                previous = current
                current, _ = await read_checkpoint(archive, checkpoint)
                assert current.heartbeat_id != previous.heartbeat_id
                assert current == replace(
                    active, cut=pending_cut, heartbeat_id=current.heartbeat_id
                )

            cleaned = await collect_archive(cuts, sealed_at + timedelta(hours=2))
            assert cleaned.status == CleanupStatus.COMPLETED
            assert cleaned.deleted == page_count(legacy.index) + 1
            assert (await read_checkpoint(archive, checkpoint))[0] == current

        async with open_cuts(source, endpoint, checkpoint, location) as recovery_cuts:
            confirmed = await restore_inventory(
                recovery_cuts.archive, checkpoint, tmp_path / "confirmed"
            )
            assert confirmed.cut == cut
            latest = await recovery_cuts.latest(initial_cut)
            assert latest is not None
            assert latest.cut == confirmed.cut
            assert latest.format_version == 3
            assert latest.cleanup and latest.cleanup.protected == latest.index
            archived = [entry async for entry in recovery_cuts.entries(latest)]
            digests = {entry.key: entry.digest for entry in archived}
            assert digests == expected
            assert all(entry.version_id for entry in archived)
            replay = []
            for entry in reversed(archived):
                response = await recovery_cuts.feed.get(
                    entry.key, params={"versionId": entry.version_id}
                )
                response.raise_for_status()
                assert response.headers["x-amz-version-id"] == entry.version_id
                replay.append((entry.key, response.content))

        async with open_cuts(
            source, history_endpoint, history_checkpoint, location
        ) as cuts:
            stand.clock.attach(cuts.archive)
            history = ArchiveHistory(cuts=cuts, page_size=1)
            latest_point = await history.latest()
            assert latest_point.cut == cut
            saved = json.decode(request_path.read_bytes(), type=PinRequest)
            pinned = await SnapshotPins(history=history).pin(saved)
            assert pinned == saved.pin
            assert await history.at_or_before(initial_cut) == pinned.target
            original_files = [row async for row in history.files(pinned.target)]
            historical_sums = {
                item.key: item.digest async for item in history.entries(pinned.target)
            }
            assert historical_sums == {key: expected[key] for key in initial}
            assert {
                key: body async for key, body in history.files(latest_point)
            } == files
            assert await history.latest() == latest_point

        async with target.connect() as connection:
            await restore(
                connection, original_files, historical_sums, pinned.target.cut
            )
            assert await read_inventory(connection, initial_cut) == first
            await verify_inventory(connection, baseline, initial_cut)
            await connection.rollback()

        with pytest.raises(AssertionError, match="Different recovery cut"):
            async with target.begin() as connection:
                await verify_inventory(connection, baseline, cut)

        for remove, reason in (
            (True, "Incomplete table aggregate_streams"),
            (False, "Changed content in domain_events"),
        ):
            damaged = damaged_profile(files, remove=remove)

            with pytest.raises(AssertionError, match=reason):
                async with target.begin() as connection:
                    await restore(
                        connection, list(damaged.items()), manifest(damaged), cut
                    )
                    actual = await read_inventory(connection, cut)
                    if remove:
                        assert actual.heads.streams.keys() < delta.heads.streams.keys()
                        assert actual.hashes.keys() < expected_blocks.keys()
                    else:
                        assert actual.heads == delta.heads
                        assert actual.hashes.keys() == expected_blocks.keys()
                        assert actual.hashes != expected_blocks

                    await verify_inventory(connection, witness, cut)

            async with target.connect() as connection:
                for table in TABLES:
                    assert (
                        await connection.execute(select(table).limit(1))
                    ).first() is None

        async with target.begin() as connection:
            await restore(connection, replay + replay, digests, confirmed.cut)
            actual = await read_inventory(connection, cut)
            assert actual.heads == delta.heads
            assert actual.hashes == expected_blocks
            await verify_inventory(connection, witness, cut)

        rebuilt = await export_inventory(
            target, await timestamp(target), tmp_path / "recovery"
        )
        assert rebuilt == replace(
            confirmed, cut=rebuilt.cut, directory=rebuilt.directory
        )

        async with source.connect() as original, target.connect() as restored:
            for table in TABLES:
                statement = select(table).order_by(*table.primary_key.columns)
                rows = (await original.execute(statement)).all()
                assert rows == (await restored.execute(statement)).all()
                print(table.name, len(rows))

        async with (
            create_container(engine_provider(target)) as recovery,
            recovery() as copy,
        ):
            await verify_history(copy, publications)

    finally:
        await source.dispose()
        await target.dispose()
        await admin.close()
