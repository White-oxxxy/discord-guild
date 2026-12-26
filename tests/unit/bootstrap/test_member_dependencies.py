from dishka import AsyncContainer
from sqlalchemy.ext.asyncio import AsyncSession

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
from src.application.command.member.validator import MemberCommandValidator
from src.application.ports.event_bus import EventBus
from src.domain.event_store.base import EventStore
from src.domain.factories.member_reassessment import MemberReassessmentFactory
from src.domain.factories.member_reconciliation import MemberReconciliationEventFactory
from src.domain.policies.member_evidence import MemberEvidencePolicy
from src.domain.policies.member_reassessment import MemberReassessmentPolicy
from src.domain.validators.member_reconciliation import MemberReconciliationValidator
from src.infra.adapters.inbox_outbox.convertors.outbox.events import (
    DirectoryEventConvertor,
)
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.validators.history import HistoryEventValidator
from src.infra.adapters.observations.base import ObservationValidator
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from src.infra.db.session import WriteSession


async def test_member_dependencies_across_requests(container: AsyncContainer) -> None:
    shared: tuple[type[object], ...] = (
        MemberReconciliationValidator,
        MemberEvidencePolicy,
        MemberReassessmentPolicy,
        MemberReassessmentFactory,
        MemberReconciliationEventFactory,
        MemberObservationFactory,
        MemberCommandValidator,
        MemberRevisionCommandValidator,
        MemberReviewCommandValidator,
        ObservationValidator,
        HistoryEventValidator,
        DirectoryEventConvertor,
    )
    scoped: tuple[type[object], ...] = (
        EventStore,
        EventBus,
        LateMemberResolver,
        MemberTransitionRecovery,
        ObserveGuildMemberCommandHandler,
        RegisterMemberEvidenceHandler,
        ConfirmMemberPresenceHandler,
        OpenMemberReconciliationCommandHandler,
        AddMemberReconciliationEvidenceCommandHandler,
        FinishMemberReconciliationCommandHandler,
        ReassessMemberReconciliationCommandHandler,
        ReevaluateMemberReconciliationCommandHandler,
        ReviseMemberHistoryCommandHandler,
        Quarantine,
        DirectoryObservationHandler,
    )

    async with (
        WriteSession() as first_session,
        WriteSession() as second_session,
        container(context={AsyncSession: first_session}) as first,
        container(context={AsyncSession: second_session}) as second,
    ):
        assert await first.get(WriteSession) is first_session
        assert await second.get(WriteSession) is second_session

        for component in shared:
            instance = await container.get(component)
            assert await first.get(component) is instance
            assert await second.get(component) is instance

        for component in scoped:
            instance = await first.get(component)
            assert await first.get(component) is instance
            assert await second.get(component) is not instance
