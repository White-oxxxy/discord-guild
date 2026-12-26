"""Expose only the quarantine metadata needed for barrier review"""

from collections.abc import Sequence

from alembic import op

revision: str = "0028"
down_revision: str | Sequence[str] | None = "0027"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        "CREATE VIEW public.inbox_review_quarantine AS "
        "SELECT id, version, status, admitted_event_id FROM public.kafka_quarantine"
    )


def downgrade() -> None:
    op.execute("DROP VIEW public.inbox_review_quarantine")
