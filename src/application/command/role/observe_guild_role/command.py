from dataclasses import dataclass, field
from typing import Literal

from src.application.command.observation import ObservationCommand
from src.domain.values.guild_role.base import RoleDetails


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ObserveGuildRoleCommand(ObservationCommand):
    role_id: str
    action: Literal["create", "update", "delete", "snapshot"]
    details: RoleDetails | None = field(default=None, repr=False)
