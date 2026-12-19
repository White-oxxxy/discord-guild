from dishka import Provider, Scope, provide

from src.application.command.coverage.observe_coverage.handler import (
    ObserveCoverageCommandHandler,
)
from src.application.command.member.observe_guild_member.handler import (
    ObserveGuildMemberCommandHandler,
)
from src.application.command.member.role_deletion import RoleAssignmentCloser
from src.application.command.member_audit.observe_guild_member_audit.handler import (
    ObserveGuildMemberAuditCommandHandler,
)
from src.application.command.role.observe_guild_role.handler import (
    ObserveGuildRoleCommandHandler,
)


class CommandsProvider(Provider):
    role_assignment_closer = provide(RoleAssignmentCloser, scope=Scope.REQUEST)
    observe_guild_member = provide(
        ObserveGuildMemberCommandHandler, scope=Scope.REQUEST
    )
    observe_guild_member_audit = provide(
        ObserveGuildMemberAuditCommandHandler, scope=Scope.REQUEST
    )
    observe_guild_role = provide(ObserveGuildRoleCommandHandler, scope=Scope.REQUEST)
    observe_coverage = provide(ObserveCoverageCommandHandler, scope=Scope.REQUEST)
