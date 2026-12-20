from dataclasses import dataclass
from itertools import batched

from src.application.command.member.history.factory import MemberHistoryFactoryV1
from src.application.command.member.snapshots import SnapshotFactory
from src.application.ports.event_bus import EventBus, PublishedEvent
from src.application.ports.readers.member_role.reader import MemberRoleReader
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.event.member import MemberRoleDeletedDomainEvent
from src.domain.event.role import GuildRoleDeletedDomainEvent
from src.domain.event_store.base import MEMBER_HISTORY, EventStore, StreamAppend
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.values.member.base import MemberObservation


@dataclass(
    slots=True,
    kw_only=True,
)
class RoleAssignmentCloser:
    _member_roles: MemberRoleReader
    _event_store: EventStore
    _event_bus: EventBus

    async def close(self, deletion: GuildRoleDeletedDomainEvent) -> None:
        origin = deletion.observation
        key = origin.key
        members = await self._member_roles.active_members(key)
        streams: list[StreamAppend] = []
        publications: list[PublishedEvent] = []

        for batch in batched(members, 500):
            histories = await self._event_store.load_many(list(batch))

            for aggregate_id in batch:
                history = histories[aggregate_id]
                member = GuildMemberAggregate.rehydrate(history)

                if (
                    member.key is None
                    or member.key.guild_id != key.guild_id
                    or member.membership_id is None
                    or member.roles is None
                    or key.role_id not in member.roles.ids
                ):
                    raise CorruptedStreamException()

                observation = MemberObservation(
                    key=member.key,
                    observation_id=origin.observation_id,
                    position=origin.stream_position,
                    source=origin.source,
                    delivery=origin.delivery,
                    observed_at=origin.observed_at,
                )
                event = MemberRoleDeletedDomainEvent(
                    aggregate_id=member.id,
                    membership_id=member.membership_id,
                    role_id=key.role_id,
                    observation=observation,
                    occurred_at=origin.occurred_at,
                )

                member.observe(event)

                events = member.pull_events()

                if not events:
                    continue

                streams.append(
                    StreamAppend(events=events, expected_version=member.loaded_version)
                )

                snapshot = SnapshotFactory.from_member(
                    member,
                    valid_from=event.effective_at,
                    sync_id=None,
                )
                publications.append(snapshot)

        entries = await self._event_store.save_batch(
            streams,
            observation_id=origin.observation_id,
        )

        for entry in entries:
            if entry.sequence_name == MEMBER_HISTORY:
                publications.append(MemberHistoryFactoryV1.from_entry(entry))

        if publications:
            await self._event_bus.publish(tuple(publications))
