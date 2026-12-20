from dishka import AsyncContainer
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.command.member.late import LateMemberResolver
from src.application.command.member.observations import MemberObservationFactory
from src.application.command.member.observe_guild_member.handler import (
    ObserveGuildMemberCommandHandler,
)
from src.application.command.member.reconciliation import MemberTransitionRecovery
from src.application.command.member.revise_member_history.handler import (
    ReviseMemberHistoryCommandHandler,
)
from src.application.command.member.revise_member_history.validator import (
    MemberRevisionCommandValidator,
)
from src.application.command.member.validator import MemberCommandValidator
from src.application.ports.event_bus import EventBus
from src.domain.event_store.base import EventStore
from src.domain.factories.member_reconciliation import MemberReconciliationEventFactory
from src.domain.policies.member_evidence import MemberEvidencePolicy
from src.domain.validators.member_reconciliation import MemberReconciliationValidator
from src.infra.adapters.inbox_outbox.convertors.outbox.events import (
    DirectoryEventConvertor,
)
from src.infra.adapters.inbox_outbox.history_validator import HistoryEventValidator
from src.infra.adapters.observations.base import ObservationValidator
from src.infra.adapters.observations.directory import DirectoryObservationHandler


async def test_member_dependencies_across_requests(container: AsyncContainer) -> None:
    shared: tuple[type[object], ...] = (
        MemberReconciliationValidator,
        MemberEvidencePolicy,
        MemberReconciliationEventFactory,
        MemberObservationFactory,
        MemberCommandValidator,
        MemberRevisionCommandValidator,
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
        ReviseMemberHistoryCommandHandler,
        DirectoryObservationHandler,
    )

    async with (
        AsyncSession() as first_session,
        AsyncSession() as second_session,
        container(context={AsyncSession: first_session}) as first,
        container(context={AsyncSession: second_session}) as second,
    ):
        for component in shared:
            instance = await container.get(component)
            assert await first.get(component) is instance
            assert await second.get(component) is instance

        for component in scoped:
            instance = await first.get(component)
            assert await first.get(component) is instance
            assert await second.get(component) is not instance
