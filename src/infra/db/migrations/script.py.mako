<%!
def operations(body):
    return "\n".join(line for line in body.splitlines() if not line.lstrip().startswith("# ###")).strip() or "pass"
%>\
<%
up = operations(upgrades or "")
down = operations(downgrades or "")
%>\
${repr(message)}

from collections.abc import Sequence

% if "sa." in up or "sa." in down:
import sqlalchemy as sa
% endif
% if "op." in up or "op." in down:
from alembic import op
% endif
${imports if imports else ""}

revision: str = ${repr(up_revision)}
down_revision: str | Sequence[str] | None = ${repr(down_revision)}
branch_labels: str | Sequence[str] | None = ${repr(branch_labels)}
depends_on: str | Sequence[str] | None = ${repr(depends_on)}


def upgrade() -> None:
    ${up}


def downgrade() -> None:
    ${down}
