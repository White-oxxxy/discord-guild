import json
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
from uuid import UUID
from xml.etree import ElementTree

from httpx2 import AsyncClient
from sqlalchemy import Table
from sqlalchemy.ext.asyncio import AsyncConnection

from src.domain.uuid7 import uuid7_native
from src.infra.db.models.base import BaseModel

TABLES = tuple(
    BaseModel.metadata.tables[name]
    for name in (
        "aggregate_streams",
        "domain_events",
        "event_sequences",
        "event_sequence_entries",
    )
)


async def object_keys(client: AsyncClient) -> list[str]:
    response = await client.get("", params={"list-type": "2"})
    response.raise_for_status()
    root = ElementTree.fromstring(response.content)
    assert root.findtext("{*}IsTruncated") == "false"

    return sorted(item.text for item in root.findall(".//{*}Key") if item.text)


async def download(client: AsyncClient, key: str) -> bytes:
    response = await client.get(key)
    response.raise_for_status()
    return response.content


def manifest(files: dict[str, bytes]) -> dict[str, str]:
    return {key: sha256(body).hexdigest() for key, body in files.items()}


def damaged_profile(files: dict[str, bytes], *, remove: bool) -> dict[str, bytes]:
    profiles = set()

    for name, body in files.items():
        if "-aggregate_streams-" not in name:
            continue

        for line in body.splitlines():
            row = json.loads(line)["after"]

            if row["aggregate_type"] == "DiscordProfile":
                profiles.add(row["aggregate_id"])

    (profile,) = profiles
    damaged = {}
    replacement = str(uuid7_native())

    for name, body in files.items():
        lines = []
        for line in body.splitlines(keepends=True):
            change = json.loads(line)
            row = change["after"]

            if row.get("aggregate_id") == profile:
                if remove:
                    continue

                if "-domain_events-" in name:
                    row["event_id"] = replacement
                    line = json.dumps(change).encode() + b"\n"

            lines.append(line)

        if lines:
            damaged[name] = b"".join(lines)

    return damaged


def decode(table: Table, row: dict) -> dict:
    assert set(row) == set(table.columns.keys())
    for column in table.columns:
        value = row[column.name]
        kind = column.type.python_type

        if value is not None and kind in (UUID, Decimal):
            row[column.name] = kind(value)

        elif value is not None and kind is datetime:
            row[column.name] = datetime.fromisoformat(value)

    return row


def verify_intervals(
    latest: dict[tuple[str, tuple], Decimal],
    versions: dict[tuple[str, tuple, Decimal], dict],
) -> None:
    streams: dict[tuple, int] = {}
    sequences: dict[tuple, int] = {}
    events: dict[tuple, list[int]] = defaultdict(list)
    positions: dict[tuple, list[int]] = defaultdict(list)

    for (name, key), timestamp in latest.items():
        row = versions[name, key, timestamp]

        match name:
            case "aggregate_streams":
                streams[key] = row["current_version"]

            case "domain_events":
                events[(row["aggregate_id"],)].append(row["aggregate_version"])

            case "event_sequences":
                sequences[key] = int(row["last_position"])

            case "event_sequence_entries":
                sequence = row["sequence_name"], row["sequence_key"]
                positions[sequence].append(int(row["position"]))

    for boundaries, observed in ((streams, events), (sequences, positions)):
        assert observed.keys() <= boundaries.keys(), "Unknown stream or sequence"

        for key, end in boundaries.items():
            values = sorted(observed[key])
            assert len(values) == end, "Incomplete interval"
            assert all(value == i for i, value in enumerate(values, 1)), "Position gap"


async def restore(
    connection: AsyncConnection,
    files: list[tuple[str, bytes]],
    expected: dict[str, str],
    cut: Decimal,
) -> None:
    assert manifest(dict(files)) == expected, "Incomplete archive"
    versions: dict[tuple[str, tuple, Decimal], dict] = {}
    latest: dict[tuple[str, tuple], Decimal] = {}

    for name, body in files:
        assert sha256(body).hexdigest() == expected[name]
        (table,) = (table for table in TABLES if f"-{table.name}-" in name)

        for line in body.splitlines():
            change = json.loads(line, parse_float=Decimal)
            updated = Decimal(change["updated"])
            if updated > cut:
                continue

            key = tuple(change["key"])
            row = change["after"]
            assert row is not None
            assert key == tuple(row[column.name] for column in table.primary_key)
            identity = table.name, key, updated
            assert versions.setdefault(identity, row) == row
            latest[table.name, key] = max(
                updated, latest.get((table.name, key), updated)
            )

    verify_intervals(latest, versions)

    for table in TABLES:
        rows = [
            decode(table, versions[name, key, timestamp])
            for (name, key), timestamp in latest.items()
            if name == table.name
        ]
        assert rows
        await connection.execute(table.insert(), rows)
