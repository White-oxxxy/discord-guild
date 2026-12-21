from dishka import Provider, Scope, provide

from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.application.ports.readers.directory_sync.reader import DirectorySyncReader
from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.application.ports.readers.member_reassessment.reader import (
    MemberReassessmentReader,
)
from src.application.ports.readers.member_role.reader import MemberRoleReader
from src.infra.readers.directory_position import SQLAlchemyDirectoryPositionReader
from src.infra.readers.directory_sync import SQLAlchemyDirectorySyncReader
from src.infra.readers.member_history import SQLAlchemyMemberHistoryReader
from src.infra.readers.member_reassessment import SQLAlchemyMemberReassessmentReader
from src.infra.readers.member_reconciliation import MemberReconciliationDependencyReader
from src.infra.readers.member_role import SQLAlchemyMemberRoleReader


class ReadersProvider(Provider):
    directory_position = provide(
        SQLAlchemyDirectoryPositionReader,
        provides=DirectoryPositionReader,
        scope=Scope.REQUEST,
    )
    directory_sync = provide(
        SQLAlchemyDirectorySyncReader,
        provides=DirectorySyncReader,
        scope=Scope.REQUEST,
    )
    member_history = provide(
        SQLAlchemyMemberHistoryReader,
        provides=MemberHistoryReader,
        scope=Scope.REQUEST,
    )
    member_reassessment = provide(
        SQLAlchemyMemberReassessmentReader,
        provides=MemberReassessmentReader,
        scope=Scope.REQUEST,
    )
    member_dependencies = provide(
        MemberReconciliationDependencyReader, scope=Scope.REQUEST
    )
    member_role = provide(
        SQLAlchemyMemberRoleReader,
        provides=MemberRoleReader,
        scope=Scope.REQUEST,
    )
