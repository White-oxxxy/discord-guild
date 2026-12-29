from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock, patch
from uuid import uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.archive.exception import ArchiveException
from src.infra.adapters.archive.inventory.builder import InventoryBuilder
from src.infra.adapters.archive.inventory.checkpoint import decode_checkpoint
from src.infra.adapters.archive.inventory.exception import (
    InventoryCutExpiredException,
    InventoryOriginMismatchException,
)
from src.infra.adapters.archive.inventory.planning.exception import (
    InventoryPlanRejectedException,
)
from src.infra.adapters.archive.inventory.planning.storage import scope_of
from src.infra.adapters.archive.inventory.receipt import (
    InventoryBaseline,
    InventoryReceipt,
)
from src.infra.adapters.archive.settings import InventorySettings
from tests.factories.inventory_builder import inventory_builder
from tests.factories.inventory_plan import plan_scenario, upload_previous


@pytest.mark.parametrize("version", [0, 1, 2, 3, 4])
async def test_prepare_without_changing_archive(
    inventory_engine: AsyncEngine,
    inventory_archive: tuple[str, str],
    moto_endpoint: str,
    tmp_path: Path,
    version: int,
) -> None:
    async with plan_scenario(
        inventory_engine, inventory_archive, moto_endpoint, tmp_path, version
    ) as scenario:
        preparer = scenario.preparer
        binding = scenario.binding
        receipt = scenario.receipt
        client = scenario.client
        target = binding.target
        workspace = tmp_path / "work"
        workspace.mkdir()

        with patch.object(
            client, "_make_api_call", wraps=client._make_api_call
        ) as calls:
            plan = await preparer.prepare(binding, workspace)

        assert {call.args[0] for call in calls.await_args_list} <= {
            "GetObject",
            "GetBucketVersioning",
            "ListObjectVersions",
        }
        assert not list(workspace.iterdir())
        assert plan.binding == binding
        assert decode_checkpoint(plan.checkpoint_bytes) == plan.checkpoint
        assert plan.checkpoint.format_version == 5
        assert plan.checkpoint.scope == scope_of(target)
        assert plan.checkpoint.origin == receipt.origin
        assert plan.checkpoint.stream_origins == receipt.stream_origins
        assert plan.checkpoint.layout_revision == max(0, version - 1)
        assert plan.checkpoint.heads == receipt.heads
        assert plan.checkpoint.blocks == receipt.blocks

        if binding.previous is not None:
            assert plan.receipt.compared_to is not None
            assert plan.receipt.compared_to.origin is None
            assert plan.receipt.cut == receipt.cut

        else:
            assert plan.receipt.compared_to is None
            assert plan.receipt.cut > receipt.cut


async def test_rewrite_of_identical_checkpoint_invalidates_plan(
    inventory_engine: AsyncEngine,
    inventory_archive: tuple[str, str],
    moto_endpoint: str,
    tmp_path: Path,
) -> None:
    async with plan_scenario(
        inventory_engine, inventory_archive, moto_endpoint, tmp_path, 4
    ) as scenario:
        original = InventoryBuilder.build
        workspace = tmp_path / "work"
        workspace.mkdir()

        async def rewrite(
            builder: InventoryBuilder,
            destination: Path,
            *,
            cut: Decimal,
            previous: InventoryBaseline,
        ) -> InventoryReceipt:
            result = await original(builder, destination, cut=cut, previous=previous)
            updated = await upload_previous(
                scenario.client,
                scenario.binding.target,
                4,
                scenario.directory,
                scenario.receipt,
            )
            previous_root = scenario.binding.previous
            assert previous_root is not None
            assert previous_root.etag == updated.etag
            assert previous_root.version_id != updated.version_id

            return result

        with patch.object(InventoryBuilder, "build", rewrite):
            with pytest.raises(
                InventoryPlanRejectedException, match="checkpoint changed"
            ):
                await scenario.preparer.prepare(scenario.binding, workspace)

        assert not list(workspace.iterdir())


@pytest.mark.parametrize("reason", ["marker", "schema", "origin", "corrupt", "expired"])
async def test_refusal_cleans_workspace(
    inventory_engine: AsyncEngine,
    inventory_archive: tuple[str, str],
    moto_endpoint: str,
    tmp_path: Path,
    reason: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with plan_scenario(
        inventory_engine, inventory_archive, moto_endpoint, tmp_path, 3
    ) as scenario:
        workspace = tmp_path / "work"
        workspace.mkdir()
        binding = scenario.binding
        target = binding.target
        client = scenario.client
        previous = binding.previous
        assert previous is not None
        expected: type[ArchiveException] = InventoryPlanRejectedException

        match reason:
            case "marker":
                await client.put_object(
                    Bucket=target.checkpoint_bucket,
                    Key=target.checkpoint_key,
                    Body=b"old",
                )
                await client.delete_object(
                    Bucket=target.checkpoint_bucket, Key=target.checkpoint_key
                )

            case "schema":
                binding = replace(binding, schema_digest="0" * 64)

            case "origin":
                expected = InventoryOriginMismatchException
                binding = replace(
                    binding, origin=replace(binding.origin, cluster_id=uuid7())
                )

            case "corrupt":
                pin = replace(previous.heads, size=previous.heads.size + 1)
                binding = replace(binding, previous=replace(previous, heads=pin))

            case "expired":
                expected = InventoryCutExpiredException

                expired = AsyncMock(
                    side_effect=InventoryCutExpiredException(cut=scenario.receipt.cut)
                )
                monkeypatch.setattr(InventoryBuilder, "build", expired)

        with pytest.raises(expected):
            await scenario.preparer.prepare(binding, workspace)

        assert not list(workspace.iterdir())


@pytest.mark.parametrize(
    "ddl",
    [
        "ALTER TABLE event_sequences ALTER PRIMARY KEY USING COLUMNS (sequence_key, sequence_name)",
        "ALTER TABLE event_sequence_entries ADD COLUMN extra_probe STRING NULL",
        "ALTER TABLE event_sequence_entries RENAME TO previous_entries",
    ],
)
async def test_schema_binding_covers_table_columns_and_key_order(
    inventory_engine: AsyncEngine, ddl: str
) -> None:
    source = inventory_builder(inventory_engine, InventorySettings())._source
    snapshot = await source.snapshot()
    original = await source.schema_digest(snapshot.origin, snapshot.cut)

    async with inventory_engine.begin() as connection:
        await connection.exec_driver_sql(ddl)

        if "RENAME" in ddl:
            await connection.exec_driver_sql(
                "CREATE TABLE event_sequence_entries (LIKE previous_entries INCLUDING ALL)"
            )

    assert await source.schema_digest(snapshot.origin, snapshot.cut) == original
    assert await source.schema_digest(snapshot.origin) != original
