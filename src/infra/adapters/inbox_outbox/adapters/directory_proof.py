from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import and_, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.event.base import DomainEvent
from src.domain.event.directory_sync import (
    GuildDirectorySyncCompletedDomainEvent,
    GuildDirectorySyncDomainEvent,
    GuildDirectorySyncFailedDomainEvent,
    GuildDirectorySyncStartedDomainEvent,
)
from src.domain.event.member import GuildMemberDomainEvent
from src.domain.event.member_audit import GuildMemberAuditObservedDomainEvent
from src.domain.event.role import (
    GuildRoleCreatedDomainEvent,
    GuildRoleDeletedDomainEvent,
    GuildRoleDomainEvent,
    GuildRoleStateDomainEvent,
)
from src.domain.event_store.base import AggregateType, StreamKey
from src.domain.values.member.base import MemberObservation
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.adapters.inbox_outbox.review.types import BarrierReviewReason
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    DirectoryObservation,
    GuildDirectorySyncObservedIntegrationEvent,
    GuildMemberAuditObservedIntegrationEvent,
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.adapters.observations.member_audit.convertor import (
    MemberAuditObservationConvertor,
)
from src.infra.adapters.observations.role.convertor import RoleObservationConvertor
from src.infra.db.convertors.event_store import AggregateStreamModelConvertor
from src.infra.db.models.event_store import AggregateStreamModel, DomainEventModel
from src.infra.db.policies.stream import StreamKeyPolicy


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class DirectoryCommandProof:
    _session: AsyncSession
    _history: DomainEventModelMapper

    @staticmethod
    def primary_stream(event: DirectoryObservation) -> StreamKey | None:
        match event:
            case GuildMemberObservedIntegrationEvent():
                aggregate_type = AggregateType.GUILD_MEMBER
                entity_id = event.user_id

            case GuildRoleObservedIntegrationEvent():
                aggregate_type = AggregateType.GUILD_ROLE
                entity_id = event.role_id

            case GuildMemberAuditObservedIntegrationEvent():
                aggregate_type = AggregateType.GUILD_MEMBER_AUDIT
                entity_id = event.audit_entry_id

            case GuildDirectorySyncObservedIntegrationEvent():
                aggregate_type = AggregateType.GUILD_DIRECTORY_SYNC
                entity_id = str(event.sync_id)

            case _:
                return None

        return StreamKey(
            aggregate_type=aggregate_type,
            guild_id=event.guild_id,
            entity_id=entity_id,
        )

    async def check(
        self, event: DirectoryObservation, *, processed_at: datetime
    ) -> BarrierReviewReason:
        key = self.primary_stream(event)

        if key is None:
            return BarrierReviewReason.CONFLICT

        history = DomainEventModel
        stream = AggregateStreamModel

        consistent = func.bool_and(
            and_(
                history.recorded_at == processed_at,
                history.aggregate_version <= stream.current_version,
            )
        ).over()
        statement = (
            select(history, consistent.label("consistent"))
            .join(stream, stream.aggregate_id == history.aggregate_id)
            .where(
                stream.aggregate_type == key.aggregate_type.value,
                stream.stream_key == AggregateStreamModelConvertor.encode_key(key),
                history.observation_id == event.observation_id,
            )
            .order_by(history.aggregate_version)
            .limit(1)
            .execution_options(populate_existing=True)
        )
        result = (await self._session.execute(statement)).one_or_none()

        if result is None:
            return BarrierReviewReason.MISSING_HISTORY

        if not result.consistent:
            return BarrierReviewReason.CONFLICT

        fact = self._history.from_orm(result[0])

        if not self.matches(event, fact, key):
            return BarrierReviewReason.CONFLICT

        return BarrierReviewReason.AUTOMATIC

    @staticmethod
    def matches(event: DirectoryObservation, fact: DomainEvent, key: StreamKey) -> bool:
        if not isinstance(
            fact,
            (
                GuildMemberDomainEvent,
                GuildRoleDomainEvent,
                GuildMemberAuditObservedDomainEvent,
                GuildDirectorySyncDomainEvent,
            ),
        ):
            return False

        observation = fact.observation
        position = (
            observation.position
            if isinstance(observation, MemberObservation)
            else observation.stream_position
        )

        if (
            StreamKeyPolicy.for_event(fact) != key
            or observation.observation_id != event.observation_id
            or observation.observed_at != event.observed_at
            or observation.delivery != event.delivery
            or position != event.stream_position
        ):
            return False

        match event, fact:
            case GuildMemberObservedIntegrationEvent(), GuildMemberDomainEvent():
                return fact.observation.source == event.source

            case (
                GuildMemberAuditObservedIntegrationEvent(),
                GuildMemberAuditObservedDomainEvent(),
            ):
                command = MemberAuditObservationConvertor.to_command(event)

                return (
                    fact.observation.source == event.source
                    and fact.observation.key.user_id.value == event.user_id
                    and fact.entry == command.entry
                )

            case GuildRoleObservedIntegrationEvent(), GuildRoleDeletedDomainEvent():
                return (
                    fact.observation.source == event.source and event.action == "delete"
                )

            case GuildRoleObservedIntegrationEvent(), GuildRoleStateDomainEvent():
                command = RoleObservationConvertor.to_command(event)

                return (
                    fact.observation.source == event.source
                    and isinstance(fact, GuildRoleCreatedDomainEvent)
                    == (event.action == "create")
                    and fact.details == command.details
                )

            case (
                GuildDirectorySyncObservedIntegrationEvent(),
                GuildDirectorySyncDomainEvent(),
            ):
                if fact.observation.scope != event.scope:
                    return False

                match fact:
                    case GuildDirectorySyncStartedDomainEvent():
                        return event.status == "started"

                    case GuildDirectorySyncCompletedDomainEvent():
                        return (
                            event.status == "completed"
                            and fact.item_count == event.item_count
                        )

                    case GuildDirectorySyncFailedDomainEvent():
                        return (
                            event.status == "failed"
                            and fact.failure_code == event.failure_code
                        )

        return False
