from dataclasses import replace
from unittest.mock import AsyncMock
from uuid import uuid4

from src.domain.event_store.base import MEMBER_HISTORY, SequenceEntry
from src.domain.values.member.base import MemberKey
from src.infra.projections.control.checkpoints import ProjectionCheckpoints
from src.infra.projections.control.targets import ProjectionTargets
from src.infra.projections.control.types import MEMBER_HISTORY_GROUP
from src.infra.projections.control.writer import MemberHistoryTargetWriter
from tests.factories.member_history import make_discovery


async def test_batch_keeps_only_the_highest_position_per_guild(
    member_key: MemberKey,
) -> None:
    checkpoints = AsyncMock(spec=ProjectionCheckpoints)
    targets = AsyncMock(spec=ProjectionTargets)
    writer = MemberHistoryTargetWriter(_checkpoints=checkpoints, _targets=targets)
    event = make_discovery(member_key)
    first = SequenceEntry(
        id=uuid4(),
        sequence_name=MEMBER_HISTORY,
        sequence_key=member_key.guild_id.value,
        position=1,
        recorded_at=event.created_at,
        event=event,
    )

    await writer.appended(
        [
            replace(first, position=3),
            replace(first, sequence_key="22", position=7),
            first,
            replace(first, position=2),
            replace(first, sequence_key="22", sequence_name="other"),
            replace(first, sequence_name="other", position=99),
        ]
    )

    checkpoints.initialize_many.assert_awaited_once_with(MEMBER_HISTORY_GROUP, ["11"])
    targets.mark_many.assert_awaited_once_with(MEMBER_HISTORY_GROUP, {"11": 3, "22": 7})


async def test_empty_and_unrelated_entries_do_not_touch_progress(
    member_key: MemberKey,
) -> None:
    checkpoints = AsyncMock(spec=ProjectionCheckpoints)
    targets = AsyncMock(spec=ProjectionTargets)
    writer = MemberHistoryTargetWriter(_checkpoints=checkpoints, _targets=targets)
    event = make_discovery(member_key)
    entry = SequenceEntry(
        id=uuid4(),
        sequence_name="other",
        sequence_key=member_key.guild_id.value,
        position=1,
        recorded_at=event.created_at,
        event=event,
    )

    await writer.appended([])
    await writer.appended([entry])

    checkpoints.initialize_many.assert_not_awaited()
    targets.mark_many.assert_not_awaited()
