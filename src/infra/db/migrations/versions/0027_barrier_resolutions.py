"""Record reviewed releases of individual admitted Inbox barriers"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from alembic.util.exc import CommandError

revision: str = "0027"
down_revision: str | Sequence[str] | None = "0026"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "inbox_barrier_resolutions",
        sa.Column("request_id", sa.Uuid(), nullable=False),
        sa.Column("case_id", sa.Uuid(), nullable=False),
        sa.Column("operator_id", sa.Uuid(), nullable=False),
        sa.Column(
            "recorded_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("barrier_id", sa.Uuid(), nullable=False),
        sa.Column("quarantine_id", sa.Uuid(), nullable=False),
        sa.Column("quarantine_version", sa.BigInteger(), nullable=False),
        sa.Column("scope", sa.String(), nullable=False),
        sa.Column("reason", sa.String(), nullable=False),
        sa.Column("guild_id", sa.String(), nullable=False),
        sa.Column("stream_position", sa.Numeric(20, 0), nullable=False),
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column("command_id", sa.Uuid(), nullable=False),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("evidence_id", sa.Uuid(), nullable=True),
        sa.Column("evidence_fact_id", sa.Uuid(), nullable=True),
        sa.Column("message_sha256", sa.String(), nullable=False),
        sa.Column("original_event_id", sa.Uuid(), nullable=False),
        sa.Column("original_command_id", sa.Uuid(), nullable=False),
        sa.Column("fact_id", sa.Uuid(), nullable=False),
        sa.PrimaryKeyConstraint("request_id"),
        sa.CheckConstraint(
            "quarantine_version >= 0 AND trim(guild_id) <> '' "
            "AND length(message_sha256) = 64 "
            "AND stream_position BETWEEN 0 AND 18446744073709551615 "
            "AND original_event_id <> event_id AND original_command_id <> command_id "
            "AND (evidence_id IS NULL) = (evidence_fact_id IS NULL)",
            name="ck_barrier_resolution_identity",
        ),
        sa.CheckConstraint(
            "(scope = 'guild' AND reason = 'legacy_snapshot' AND stream_position > 0) "
            "OR (scope = 'partition' AND reason = 'duplicate_checkpoint' AND evidence_id IS NULL)",
            name="ck_barrier_resolution_target",
        ),
        sa.UniqueConstraint("barrier_id", name="uq_barrier_resolution_barrier"),
    )


def downgrade() -> None:
    decisions = sa.text("SELECT 1 FROM inbox_barrier_resolutions LIMIT 1")

    if op.get_bind().scalar(decisions):
        message = "Cannot downgrade while Inbox barrier resolutions exist"
        raise CommandError(message)

    op.drop_table("inbox_barrier_resolutions")
