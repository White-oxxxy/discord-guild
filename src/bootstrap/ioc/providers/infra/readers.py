from dishka import Provider, Scope, provide

from src.application.ports.readers.member_role.reader import MemberRoleReader
from src.infra.readers.member_role import SQLAlchemyMemberRoleReader


class ReadersProvider(Provider):
    member_role = provide(
        SQLAlchemyMemberRoleReader,
        provides=MemberRoleReader,
        scope=Scope.REQUEST,
    )
