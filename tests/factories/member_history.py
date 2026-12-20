from datetime import UTC, datetime
from uuid import uuid4


def make_history_row() -> dict[str, object]:
    observed_at = datetime.now(UTC)
    fact_id = uuid4()

    return {
        "guild_id": "11",
        "user_id": "22",
        "membership_id": fact_id,
        "fact_id": fact_id,
        "revision": 1,
        "stream_position": 1,
        "event_id": uuid4(),
        "event_type": "guild.membership.recorded",
        "event_version": 1,
        "aggregate_id": uuid4(),
        "aggregate_type": "GuildMember",
        "aggregate_version": 1,
        "source_context": "GuildDirectory",
        "observation_id": uuid4(),
        "source": "gateway",
        "delivery": "live",
        "supporting_observation_ids": [],
        "observed_at": observed_at,
        "recorded_at": observed_at,
        "action": "joined",
        "retracted": False,
    }
