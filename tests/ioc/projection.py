from dishka import Provider, Scope, provide

from src.infra.adapters.event_store.observer import SequenceAppendObserver
from src.infra.adapters.event_store.sequences import (
    EventSequences,
    ObservedEventSequences,
)
from src.infra.projections.control.checkpoints import ProjectionCheckpoints
from src.infra.projections.control.recovery import ProjectionTargetRecovery
from src.infra.projections.control.targets import ProjectionTargets
from src.infra.projections.control.writer import MemberHistoryTargetWriter


class ProjectionTestProvider(Provider):
    recovery = provide(ProjectionTargetRecovery, scope=Scope.APP)
    checkpoints = provide(ProjectionCheckpoints, scope=Scope.REQUEST)
    targets = provide(ProjectionTargets, scope=Scope.REQUEST)
    writer = provide(
        MemberHistoryTargetWriter, provides=SequenceAppendObserver, scope=Scope.REQUEST
    )
    sequences = provide(
        ObservedEventSequences,
        provides=EventSequences,
        scope=Scope.REQUEST,
        override=True,
    )
