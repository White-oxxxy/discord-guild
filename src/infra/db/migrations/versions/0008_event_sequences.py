"""Event Store sequences"""

from collections.abc import Iterator, Sequence
from datetime import datetime
from importlib import import_module
from itertools import batched
from uuid import UUID

import sqlalchemy as sa
from alembic import op
from alembic.util import CommandError
from uuid_utils import uuid7

revision: str = "0008"
down_revision: str | Sequence[str] | None = "0007"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_ACTIONS = {
    "guild.member.discovered": "discovered",
    "guild.member.joined": "joined",
    "guild.member.left": "left",
    "guild.member.role_discovered": "initial",
    "guild.member.role_assigned": "assigned",
    "guild.member.role_removed": "removed",
    "guild.member.role_deleted": "role_deleted",
    "guild.member.role_ended_with_membership": "membership_ended",
}
_CONFIRMATION = "guild.member.fact_time_confirmed"


def _time(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


def _event_rows(connection: sa.Connection) -> Iterator[sa.RowMapping]:
    cursor = ""
    params = {"types": [*_ACTIONS, _CONFIRMATION]}

    while True:
        query = sa.text(f"""
            SELECT aggregate_id, aggregate_version, event_id, event_type, schema_version,
                   payload, recorded_at
            FROM domain_events WHERE event_type IN :types {cursor}
            ORDER BY aggregate_id, aggregate_version LIMIT 500
        """).bindparams(sa.bindparam("types", expanding=True))

        rows = connection.execute(query, params).mappings().all()
        yield from rows

        if len(rows) < 500:
            return

        cursor = "AND (aggregate_id, aggregate_version) > (:aggregate, :version)"
        params.update(
            aggregate=rows[-1]["aggregate_id"], version=rows[-1]["aggregate_version"]
        )


def _facts(connection: sa.Connection) -> Iterator[tuple[sa.RowMapping, dict]]:
    previous = {}
    aggregate_id = None

    for row in _event_rows(connection):
        if row["schema_version"] != 1:
            raise CommandError("Unknown member event schema")

        if aggregate_id != row["aggregate_id"]:
            aggregate_id = row["aggregate_id"]
            previous.clear()

        data = row["payload"]
        observed = data["observation"]

        if row["event_type"] == _CONFIRMATION:
            fact_id = UUID(data["fact_id"])
            origin = previous.get(fact_id)

            if (
                origin is None
                or origin["revision"] + 1 != data["revision"]
                or origin["membership_id"] != UUID(data["membership_id"])
            ):
                raise CommandError("Missing or conflicting member fact")

            item = dict(origin)
            item["revision"] = data["revision"]
            item["supporting_observation_ids"] = [
                *origin["supporting_observation_ids"],
                UUID(observed["observation_id"]),
            ]
            item["correction_reason"] = _CONFIRMATION

            if item["action"] == "discovered":
                item["action"] = "joined"
        else:
            fact_id = row["event_id"]
            item = {
                "guild_id": observed["key"]["guild_id"],
                "user_id": observed["key"]["user_id"],
                "membership_id": UUID(data["membership_id"])
                if "membership_id" in data
                else fact_id,
                "fact_id": fact_id,
                "revision": 1,
                "role_id": data.get("role_id"),
                "action": _ACTIONS[row["event_type"]],
                "retracted": False,
                "correction_reason": None,
                "event_type": "guild.member_role.recorded"
                if "role_id" in data
                else "guild.membership.recorded",
                "event_version": 1,
                "source_context": "GuildDirectory",
                "aggregate_id": aggregate_id,
                "aggregate_type": "GuildMember",
                "observation_id": UUID(observed["observation_id"]),
                "source": observed["source"],
                "delivery": observed["delivery"],
                "supporting_observation_ids": [],
                "observed_at": _time(observed["observed_at"]),
                "last_confirmed_at": _time(observed.get("last_confirmed_at")),
                "first_conflicting_at": _time(observed.get("first_conflicting_at")),
            }

        item["aggregate_version"] = row["aggregate_version"]
        item["occurred_at"] = _time(data.get("occurred_at"))
        previous[fact_id] = item

        yield row, item


def _transfer(connection: sa.Connection, *, reverse: bool) -> None:
    counts = {
        guild: position
        for guild, position in connection.execute(
            sa.text("SELECT guild_id, last_position FROM history_positions")
        )
    }
    matched = 0

    for batch in batched(_facts(connection), 500):
        if reverse:
            query = sa.text("""
                SELECT domain_event_id, id AS event_id, position AS stream_position, recorded_at
                FROM event_sequence_entries WHERE domain_event_id IN :ids
            """)
            rows = connection.execute(
                query.bindparams(sa.bindparam("ids", expanding=True)),
                {"ids": [event["event_id"] for event, _ in batch]},
            ).mappings()
            existing = {row["domain_event_id"]: row for row in rows}
        else:
            keys = {
                (item["guild_id"], item["fact_id"], item["revision"]): event["event_id"]
                for event, item in batch
            }
            query = sa.text("""
                SELECT * FROM member_history
                WHERE (guild_id, fact_id, revision) IN :keys
            """)
            rows = connection.execute(
                query.bindparams(sa.bindparam("keys", expanding=True)),
                {"keys": list(keys)},
            ).mappings()
            existing = {
                keys[row["guild_id"], row["fact_id"], row["revision"]]: row
                for row in rows
            }

        records = []

        for event, item in batch:
            old = existing.get(event["event_id"])
            guild = item["guild_id"]

            if old is not None:
                matched += 1
                if not reverse and any(old[k] != v for k, v in item.items()):
                    raise CommandError("Member history conflicts with Event Store")

                public_id = old["event_id"]
                position = old["stream_position"]
                recorded_at = old["recorded_at"]
            elif reverse:
                raise CommandError("Missing sequence entry")
            else:
                position = counts.get(guild, 0) + 1
                counts[guild] = position
                public_id = UUID(str(uuid7()))
                recorded_at = event["recorded_at"]

            if reverse:
                records.append(
                    dict(
                        item,
                        event_id=public_id,
                        stream_position=position,
                        recorded_at=recorded_at,
                    )
                )
            else:
                records.append(
                    {
                        "id": public_id,
                        "domain_event_id": event["event_id"],
                        "sequence_name": "member-history",
                        "sequence_key": guild,
                        "position": position,
                        "recorded_at": recorded_at,
                    }
                )

        target = "member_history" if reverse else "event_sequence_entries"
        columns = ", ".join(records[0])
        values = ", ".join(f":{key}" for key in records[0])
        connection.execute(
            sa.text(f"INSERT INTO {target} ({columns}) VALUES ({values})"), records
        )

    if reverse:
        if matched != connection.scalar(
            sa.text("SELECT count(*) FROM event_sequence_entries")
        ):
            raise CommandError("Unmatched sequence entries")
        return

    if matched != connection.scalar(sa.text("SELECT count(*) FROM member_history")):
        raise CommandError("Unmatched member history revisions")

    if counts:
        connection.execute(
            sa.text(
                "INSERT INTO event_sequences VALUES ('member-history', :guild, :position)"
            ),
            [{"guild": guild, "position": pos} for guild, pos in counts.items()],
        )


def upgrade() -> None:
    connection = op.get_bind()
    if connection.scalar(
        sa.text("""
        SELECT 1 FROM history_positions p FULL JOIN (
            SELECT guild_id, count(*) AS n, max(stream_position) AS last_pos
            FROM member_history GROUP BY guild_id
        ) h ON h.guild_id = p.guild_id
        WHERE p.guild_id IS NULL OR h.guild_id IS NULL OR p.last_position != h.n
           OR p.last_position != h.last_pos LIMIT 1
    """)
    ):
        raise CommandError("Member history and position counters disagree")

    op.create_table(
        "event_sequences",
        sa.Column("sequence_name", sa.String(), primary_key=True),
        sa.Column("sequence_key", sa.String(), primary_key=True),
        sa.Column("last_position", sa.Numeric(20, 0), nullable=False),
        sa.CheckConstraint("last_position BETWEEN 1 AND 18446744073709551615"),
    )
    op.create_table(
        "event_sequence_entries",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column(
            "domain_event_id",
            sa.Uuid(),
            sa.ForeignKey("domain_events.event_id"),
            nullable=False,
        ),
        sa.Column("sequence_name", sa.String(), nullable=False),
        sa.Column("sequence_key", sa.String(), nullable=False),
        sa.Column("position", sa.Numeric(20, 0), nullable=False),
        sa.Column("recorded_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("sequence_name", "sequence_key", "position"),
        sa.UniqueConstraint("sequence_name", "sequence_key", "domain_event_id"),
        sa.CheckConstraint("position BETWEEN 1 AND 18446744073709551615"),
    )
    _transfer(connection, reverse=False)
    op.drop_table("member_history")
    op.drop_table("history_positions")


def downgrade() -> None:
    connection = op.get_bind()
    if connection.scalar(
        sa.text(
            "SELECT 1 FROM event_sequences WHERE sequence_name != 'member-history' LIMIT 1"
        )
    ):
        raise CommandError("Cannot downgrade additional event sequences")

    import_module("src.infra.db.migrations.versions.0006_history_positions").upgrade()
    import_module("src.infra.db.migrations.versions.0007_member_history").upgrade()
    connection.execute(
        sa.text(
            "INSERT INTO history_positions SELECT sequence_key, last_position FROM event_sequences"
        )
    )
    _transfer(connection, reverse=True)
    op.drop_table("event_sequence_entries")
    op.drop_table("event_sequences")
