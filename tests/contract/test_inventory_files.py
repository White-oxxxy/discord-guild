from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from uuid import UUID

from msgspec import json

from src.infra.adapters.archive.inventory.codec import encode_record
from src.infra.adapters.archive.inventory.receipt import decode_receipt, version_of
from src.infra.adapters.archive.settings import InventorySettings
from tests.factories.inventory_builder import (
    ORIGIN,
    inventory_source,
    save_receipt,
    source_builder,
)


def test_record_encoding_preserves_the_original_representation() -> None:
    data = encode_record(
        {
            "position": Decimal("18446744073709551615"),
            "payload": {"ю": "тест", "flag": True, "other": None},
            "id": UUID(int=1),
            "created_at": datetime(2026, 12, 28, 1, 2, 3, 4, tzinfo=UTC),
        }
    )

    assert data == (
        b'{"created_at":"2026-12-28 01:02:03.000004+00:00",'
        b'"id":"00000000-0000-0000-0000-000000000001",'
        b'"payload":{"flag":true,"other":null,"\\u044e":"\\u0442\\u0435\\u0441\\u0442"},'
        b'"position":"18446744073709551615"}\n'
    )


async def test_stable_block_files_have_fixed_keys_and_exact_checksums(
    tmp_path: Path,
) -> None:
    settings = InventorySettings(block_size=2, buffer_bytes=8)
    source = inventory_source()
    builder = source_builder(source, settings)

    destination = tmp_path / "captured"
    report = await builder.build(destination)

    heads = (
        b'[["aggregate_streams","00000000-0000-0000-0000-000000000001"],3,'
        b'["GuildMember","key"],'
        b'"d9204af6f27e38526b2e595333f888641ac643f65d7e93ca4c44ab9591871701"]\n'
        b'[["aggregate_streams","00000000-0000-0000-0000-000000000002"],0,'
        b'["GuildMember","empty"],'
        b'"45fd2f9df187bc411dc80df5c4c4844ac00f4dd69bc69453f1893a5d143433d6"]\n'
        b'[["event_sequences","history","1"],2,[],'
        b'"44b6fac273af0b187d22708ea403c05bf0b47d6830ccd110c5c4873416e9a958"]\n'
    )
    blocks = (
        b'[["domain_events","00000000-0000-0000-0000-000000000001"],1,'
        b'"911169ddaaf146aff539f58c26c489af3b892dff0fe283c1c264c65ae5aa59a2"]\n'
        b'[["domain_events","00000000-0000-0000-0000-000000000001"],3,'
        b'"a3a5e715f0cc574a73c3f9bebb6bc24f32ffd5b67b387244c2c909da779a1478"]\n'
        b'[["event_sequence_entries","history","1"],1,'
        b'"a6e2b7a040683432de03a18fd8a1939a2fdf82585b364bfc874bdd4095c4cae1"]\n'
    )

    assert (destination / "heads").read_bytes() == heads
    assert (destination / "blocks").read_bytes() == blocks
    assert (destination / "receipt.json").read_bytes() == json.encode(report) + b"\n"
    assert report.heads == sha256(heads).hexdigest()
    assert report.blocks == sha256(blocks).hexdigest()
    assert report.layout_revision == 1
    assert report.format_version == 2
    assert report.origin == ORIGIN
    origins = (
        b'["00000000-0000-0000-0000-000000000001","2026-12-01 00:00:00+00:00"]\n'
        b'["00000000-0000-0000-0000-000000000002","2026-12-02 00:00:00+00:00"]\n'
    )
    assert report.stream_origins == sha256(origins).hexdigest()


async def test_previous_receipt_accepts_legacy_json_without_nested_history(
    tmp_path: Path,
) -> None:
    builder = source_builder(inventory_source(), InventorySettings())
    directory = tmp_path / "initial"
    initial = await builder.build(directory)
    previous = save_receipt(directory, initial)
    (directory / "receipt.json").rename(tmp_path / "separate.json")
    legacy = (
        b'{"cut":1798378576798123456.0000000001,"size":32,"layout_revision":0,'
        b'"heads":"'
        + initial.heads.encode()
        + b'","blocks":"'
        + initial.blocks.encode()
        + b'","heads_bytes":'
        + str(initial.heads_bytes).encode()
        + b',"blocks_bytes":'
        + str(initial.blocks_bytes).encode()
        + b"}\n"
    )
    previous.receipt_path.write_bytes(legacy)
    original = replace(initial, format_version=1, origin=None, stream_origins=None)
    assert decode_receipt(legacy) == original

    upgraded = await builder.build(
        tmp_path / "upgraded", previous=previous, cut=initial.cut
    )
    assert upgraded.compared_to is not None
    assert upgraded.compared_to == version_of(original)
    assert upgraded.origin == ORIGIN
    assert upgraded.compared_to.origin is None
    assert upgraded.stream_origins == initial.stream_origins

    second = tmp_path / "second"
    cut = Decimal("1798378576798123456.0000000002")
    current = await builder.build(second, previous=previous, cut=cut)
    replay = await builder.build(
        tmp_path / "replay", previous=save_receipt(second, current), cut=cut
    )

    assert current.compared_to is not None
    assert current.compared_to == version_of(original)
    assert current.compared_to.origin is None
    assert current.origin == ORIGIN
    assert replay.compared_to == version_of(current)
    assert version_of(replay) == version_of(current)

    document = json.encode(replay)
    assert (tmp_path / "replay" / "receipt.json").read_bytes() == document + b"\n"
    assert decode_receipt(document) == replay
    assert document.count(b'"compared_to"') == 1
    assert document.count(b'"format_version":2') == 2
    assert (
        document.count(
            b'"origin":{"cluster_id":"00000000-0000-0000-0000-000000000007","database_id":104}'
        )
        == 2
    )
    assert document.count(b'"cut":"1798378576798123456.0000000002"') == 2
    assert str(tmp_path).encode() not in document
