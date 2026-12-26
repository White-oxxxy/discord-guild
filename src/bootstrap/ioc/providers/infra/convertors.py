from dishka import Provider, Scope, provide

from src.infra.adapters.inbox_outbox.convertors.contracts import (
    IntegrationEventTypeMap,
    create_integration_event_type_map,
)
from src.infra.adapters.inbox_outbox.convertors.domain import (
    DomainEventIntegrationEventConvertor,
)
from src.infra.adapters.inbox_outbox.convertors.inbox import (
    IntegrationEventInboxMessageConvertor,
)
from src.infra.adapters.inbox_outbox.convertors.integration import (
    IntegrationEventMessageConvertor,
)
from src.infra.adapters.inbox_outbox.convertors.outbox.events import (
    DirectoryEventConvertor,
)
from src.infra.adapters.inbox_outbox.convertors.outbox.integration import (
    OutboxMessageIntegrationEventConvertor,
)
from src.infra.adapters.inbox_outbox.mappers import (
    InboxEventMapper,
    OutboxEventMapper,
)
from src.infra.adapters.inbox_outbox.validators.history import HistoryEventValidator
from src.infra.adapters.inbox_outbox.validators.integration import (
    IntegrationEventValidator,
)
from src.infra.adapters.observations.base import ObservationValidator
from src.infra.adapters.observations.coverage.convertor import (
    CoverageObservationConvertor,
)
from src.infra.adapters.observations.coverage.factory import CoverageCommandFactory
from src.infra.adapters.observations.coverage.validator import (
    CoverageObservationValidator,
)
from src.infra.adapters.observations.directory_sync.convertor import (
    DirectorySyncObservationConvertor,
)
from src.infra.adapters.observations.directory_sync.factory import (
    DirectorySyncCommandFactory,
)
from src.infra.adapters.observations.directory_sync.validator import (
    DirectorySyncObservationValidator,
)
from src.infra.adapters.observations.member.convertor import MemberObservationConvertor
from src.infra.adapters.observations.member.factory import MemberCommandFactory
from src.infra.adapters.observations.member.validator import MemberObservationValidator
from src.infra.adapters.observations.member_audit.convertor import (
    MemberAuditObservationConvertor,
)
from src.infra.adapters.observations.member_audit.factory import (
    MemberAuditCommandFactory,
)
from src.infra.adapters.observations.member_audit.validator import (
    MemberAuditObservationValidator,
)
from src.infra.adapters.observations.role.convertor import RoleObservationConvertor
from src.infra.adapters.observations.role.factory import RoleCommandFactory
from src.infra.adapters.observations.role.validator import RoleObservationValidator


class ConvertorsProvider(Provider):
    @provide(scope=Scope.APP)
    def event_type_map(self) -> IntegrationEventTypeMap:
        return create_integration_event_type_map()

    metadata_validator = provide(ObservationValidator, scope=Scope.APP)
    history_validator = provide(HistoryEventValidator, scope=Scope.APP)
    directory_event = provide(DirectoryEventConvertor, scope=Scope.APP)
    domain_event = provide(DomainEventIntegrationEventConvertor, scope=Scope.APP)
    integration_event_message = provide(
        IntegrationEventMessageConvertor,
        scope=Scope.APP,
    )
    integration_validator = provide(IntegrationEventValidator, scope=Scope.APP)
    inbox_convertor = provide(IntegrationEventInboxMessageConvertor, scope=Scope.APP)
    outbox_convertor = provide(OutboxMessageIntegrationEventConvertor, scope=Scope.APP)
    inbox_event_mapper = provide(InboxEventMapper, scope=Scope.APP)
    outbox_event_mapper = provide(OutboxEventMapper, scope=Scope.APP)
    member_validator = provide(MemberObservationValidator, scope=Scope.APP)
    member_observation = provide(MemberObservationConvertor, scope=Scope.APP)
    member_command_factory = provide(MemberCommandFactory, scope=Scope.APP)
    directory_sync_validator = provide(
        DirectorySyncObservationValidator, scope=Scope.APP
    )
    directory_sync_observation = provide(
        DirectorySyncObservationConvertor, scope=Scope.APP
    )
    directory_sync_command_factory = provide(
        DirectorySyncCommandFactory, scope=Scope.APP
    )
    member_audit_validator = provide(MemberAuditObservationValidator, scope=Scope.APP)
    member_audit_observation = provide(MemberAuditObservationConvertor, scope=Scope.APP)
    member_audit_command_factory = provide(MemberAuditCommandFactory, scope=Scope.APP)
    role_validator = provide(RoleObservationValidator, scope=Scope.APP)
    role_observation = provide(RoleObservationConvertor, scope=Scope.APP)
    role_command_factory = provide(RoleCommandFactory, scope=Scope.APP)
    coverage_validator = provide(CoverageObservationValidator, scope=Scope.APP)
    coverage_observation = provide(CoverageObservationConvertor, scope=Scope.APP)
    coverage_command_factory = provide(CoverageCommandFactory, scope=Scope.APP)
