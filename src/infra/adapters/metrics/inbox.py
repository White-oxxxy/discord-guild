from dataclasses import dataclass

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

from src.infra.adapters.inbox_outbox.message import InboxSubscription


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InboxMetrics:
    timeout_saved: Counter
    timeout_unsaved: Counter
    skipped: Counter
    hits: Counter
    misses: Counter
    expired: Counter
    conflicts: Counter
    depth: Gauge
    searches: Histogram


def create_inbox_metrics(
    registry: CollectorRegistry,
) -> dict[InboxSubscription, InboxMetrics]:
    labels = ("subscription",)
    timeout_saved = Counter(
        "discord_guild_inbox_timeout_deferrals_saved",
        "Query timeout deferrals confirmed after commit",
        labels,
        registry=registry,
    )
    timeout_unsaved = Counter(
        "discord_guild_inbox_timeout_deferrals_unsaved",
        "Query timeout deferrals not confirmed after a conflict or error",
        labels,
        registry=registry,
    )
    skipped = Counter(
        "discord_guild_inbox_circuit_skipped",
        "Inbox polls skipped while the database circuit is open or probing",
        labels,
        registry=registry,
    )
    hits = Counter(
        "discord_guild_inbox_candidate_hits",
        "Candidate claims committed",
        labels,
        registry=registry,
    )
    misses = Counter(
        "discord_guild_inbox_candidate_misses",
        "Candidates unavailable at claim",
        labels,
        registry=registry,
    )
    expired = Counter(
        "discord_guild_inbox_candidate_expired",
        "Nonempty batches evicted by TTL",
        labels,
        registry=registry,
    )
    conflicts = Counter(
        "discord_guild_inbox_serialization_conflicts",
        "Delivery attempts rolled back with SQLSTATE 40001",
        labels,
        registry=registry,
    )
    depth = Gauge(
        "discord_guild_inbox_candidate_depth",
        "Keys retained in the process",
        labels,
        registry=registry,
    )
    searches = Histogram(
        "discord_guild_inbox_candidate_search_seconds",
        "Candidate page query duration",
        labels,
        registry=registry,
    )

    return {
        subscription: InboxMetrics(
            timeout_saved=timeout_saved.labels(subscription.value),
            timeout_unsaved=timeout_unsaved.labels(subscription.value),
            skipped=skipped.labels(subscription.value),
            hits=hits.labels(subscription.value),
            misses=misses.labels(subscription.value),
            expired=expired.labels(subscription.value),
            conflicts=conflicts.labels(subscription.value),
            depth=depth.labels(subscription.value),
            searches=searches.labels(subscription.value),
        )
        for subscription in (InboxSubscription.COMMAND, InboxSubscription.EVIDENCE)
    }
