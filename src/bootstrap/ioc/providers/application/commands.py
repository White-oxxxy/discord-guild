from dishka import Provider, Scope, provide

from src.application.command.coverage.observe_coverage.handler import (
    ObserveCoverageCommandHandler,
)
from src.application.command.member.observe_guild_member.handler import (
    ObserveGuildMemberCommandHandler,
)


class CommandsProvider(Provider):
    observe_guild_member = provide(
        ObserveGuildMemberCommandHandler, scope=Scope.REQUEST
    )
    observe_coverage = provide(ObserveCoverageCommandHandler, scope=Scope.REQUEST)
