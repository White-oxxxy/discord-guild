from collections.abc import Sequence
from enum import StrEnum

from sqlalchemy import Select, Subquery, and_, or_, select, union_all

from src.infra.adapters.inbox_outbox.adapters.candidate_reader import _heads
from src.infra.adapters.inbox_outbox.candidate import InboxCandidate
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from tests.factories.barrier_inbox import filtered_heads
from tests.factories.guild_barrier import GuildBarrierProbe


class PageQuery(StrEnum):
    IDS = "ids"
    SEMI = "semi"
    DIRECT = "direct"
    SCOPED = "scoped"


def search_heads(
    probe: GuildBarrierProbe,
    subscription: InboxSubscription,
    excluded: Sequence[InboxCandidate],
    query: PageQuery,
) -> Subquery:
    if query is PageQuery.IDS:
        return filtered_heads(probe, subscription, excluded)

    row = InboxDeliveryModel
    directory = and_(
        row.source_context == "Collector",
        row.aggregate_type == "DiscordObservation",
    )
    heads = _heads(subscription, excluded).element
    assert isinstance(heads, Select)

    if query is PageQuery.SEMI:
        allowed = probe.eligible(
            select(row.id).where(directory, row.subscription == subscription)
        )
        return union_all(
            heads.where(~directory),
            heads.where(directory, row.id.in_(allowed)),
        ).subquery()

    ordinary = ~directory
    restricted = directory
    if query is PageQuery.SCOPED:
        barrier = InboxProcessingBarrierModel
        broad = select(barrier.id).where(barrier.scope != BarrierScope.GUILD).exists()
        local = (
            select(barrier.id)
            .where(
                barrier.scope == BarrierScope.GUILD,
                barrier.scope_key == row.queue_key,
            )
            .correlate(row)
            .exists()
        )

        ordinary = or_(~directory, and_(~broad, ~local))
        restricted = and_(directory, local)

    return union_all(
        heads.where(ordinary),
        probe.eligible(heads.where(restricted)),
    ).subquery()
