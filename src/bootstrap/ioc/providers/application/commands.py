from dishka import Provider, Scope, provide

from src.application.command.coverage.check import HistoryCoverageCheck
from src.application.command.coverage.observe_coverage.handler import (
    ObserveCoverageCommandHandler,
)
from src.application.command.directory_sync.check import DirectorySyncCheck
from src.application.command.directory_sync.observe_guild_directory_sync.handler import (
    ObserveGuildDirectorySyncCommandHandler,
)
from src.application.command.member.add_member_reconciliation_evidence.handler import (
    AddMemberReconciliationEvidenceCommandHandler,
)
from src.application.command.member.confirm_member_presence.handler import (
    ConfirmMemberPresenceHandler,
)
from src.application.command.member.finish_member_reconciliation.handler import (
    FinishMemberReconciliationCommandHandler,
)
from src.application.command.member.late import LateMemberResolver
from src.application.command.member.observations import MemberObservationFactory
from src.application.command.member.observe_guild_member.handler import (
    ObserveGuildMemberCommandHandler,
)
from src.application.command.member.open_member_reconciliation.handler import (
    OpenMemberReconciliationCommandHandler,
)
from src.application.command.member.reassess_member_reconciliation.handler import (
    ReassessMemberReconciliationCommandHandler,
)
from src.application.command.member.reconciliation import MemberTransitionRecovery
from src.application.command.member.reevaluate_member_reconciliation.handler import (
    ReevaluateMemberReconciliationCommandHandler,
)
from src.application.command.member.register_member_evidence.handler import (
    RegisterMemberEvidenceHandler,
)
from src.application.command.member.review.validator import MemberReviewCommandValidator
from src.application.command.member.revise_member_history.handler import (
    ReviseMemberHistoryCommandHandler,
)
from src.application.command.member.revise_member_history.validator import (
    MemberRevisionCommandValidator,
)
from src.application.command.member.role_deletion import RoleAssignmentCloser
from src.application.command.member.validator import MemberCommandValidator
from src.application.command.member_audit.observe_guild_member_audit.handler import (
    ObserveGuildMemberAuditCommandHandler,
)
from src.application.command.role.observe_guild_role.handler import (
    ObserveGuildRoleCommandHandler,
)


class CommandsProvider(Provider):
    member_observations = provide(MemberObservationFactory, scope=Scope.APP)
    member_validator = provide(MemberCommandValidator, scope=Scope.APP)
    late_member = provide(LateMemberResolver, scope=Scope.REQUEST)
    member_recovery = provide(MemberTransitionRecovery, scope=Scope.REQUEST)
    review_validator = provide(MemberReviewCommandValidator, scope=Scope.APP)
    open_member_reconciliation = provide(
        OpenMemberReconciliationCommandHandler, scope=Scope.REQUEST
    )
    add_member_reconciliation_evidence = provide(
        AddMemberReconciliationEvidenceCommandHandler, scope=Scope.REQUEST
    )
    finish_member_reconciliation = provide(
        FinishMemberReconciliationCommandHandler, scope=Scope.REQUEST
    )
    reassess_member_reconciliation = provide(
        ReassessMemberReconciliationCommandHandler, scope=Scope.REQUEST
    )
    reevaluate_member_reconciliation = provide(
        ReevaluateMemberReconciliationCommandHandler, scope=Scope.REQUEST
    )
    revision_validator = provide(MemberRevisionCommandValidator, scope=Scope.APP)
    history_coverage_check = provide(HistoryCoverageCheck, scope=Scope.REQUEST)
    directory_sync_check = provide(DirectorySyncCheck, scope=Scope.REQUEST)
    role_assignment_closer = provide(RoleAssignmentCloser, scope=Scope.REQUEST)
    observe_guild_member = provide(
        ObserveGuildMemberCommandHandler, scope=Scope.REQUEST
    )
    confirm_member_presence = provide(ConfirmMemberPresenceHandler, scope=Scope.REQUEST)
    register_member_evidence = provide(
        RegisterMemberEvidenceHandler, scope=Scope.REQUEST
    )
    revise_member_history = provide(
        ReviseMemberHistoryCommandHandler, scope=Scope.REQUEST
    )
    observe_guild_directory_sync = provide(
        ObserveGuildDirectorySyncCommandHandler, scope=Scope.REQUEST
    )
    observe_guild_member_audit = provide(
        ObserveGuildMemberAuditCommandHandler, scope=Scope.REQUEST
    )
    observe_guild_role = provide(ObserveGuildRoleCommandHandler, scope=Scope.REQUEST)
    observe_coverage = provide(ObserveCoverageCommandHandler, scope=Scope.REQUEST)
