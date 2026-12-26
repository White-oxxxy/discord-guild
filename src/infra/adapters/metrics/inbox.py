from dataclasses import dataclass

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

from src.infra.adapters.inbox_outbox.message import InboxSubscription


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InboxMetrics:
    polls: dict[str, Counter]
    processing: Histogram
    deferral: Histogram
    deferrals: dict[tuple[str, str], Counter]
    timeout_saved: Counter
    timeout_unsaved: Counter
    skipped: Counter
    claim_timeouts: Counter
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
    polls = Counter(
        "discord_guild_inbox_polls",
        "Final outcome of a listener poll",
        ("subscription", "outcome"),
        registry=registry,
    )
    outcomes = (
        "processed",
        "failed",
        "empty",
        "claim_timeout",
        "budget_exhausted",
        "deferred",
        "skipped",
        "stale",
        "error",
        "circuit_skipped",
    )
    buckets = (*Histogram.DEFAULT_BUCKETS[:-1], 15, 30, 60)
    processing = Histogram(
        "discord_guild_inbox_processing_seconds",
        "Inbox poll duration including transaction retries, excluding deferral",
        labels,
        buckets=buckets,
        registry=registry,
    )
    deferral = Histogram(
        "discord_guild_inbox_deferral_seconds",
        "Deferral duration including transaction retries",
        labels,
        buckets=buckets,
        registry=registry,
    )
    deferrals = Counter(
        "discord_guild_inbox_deferrals",
        "Final outcome of a delivery deferral after transaction retries",
        ("subscription", "reason", "outcome"),
        registry=registry,
    )
    timeout_saved = Counter(
        "discord_guild_inbox_timeout_deferrals_saved",
        "Query timeout deferrals confirmed after commit",
        labels,
        registry=registry,
    )
    timeout_unsaved = Counter(
        "discord_guild_inbox_timeout_deferrals_unsaved",
        "Query timeout deferrals not confirmed after a skip, conflict or error",
        labels,
        registry=registry,
    )
    skipped = Counter(
        "discord_guild_inbox_circuit_skipped",
        "Inbox polls skipped while the database circuit is open or probing",
        labels,
        registry=registry,
    )
    claim_timeouts = Counter(
        "discord_guild_inbox_candidate_timeouts",
        "Buffered candidate claims rolled back after a statement timeout",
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
            polls={
                outcome: polls.labels(subscription.value, outcome)
                for outcome in outcomes
            },
            processing=processing.labels(subscription.value),
            deferral=deferral.labels(subscription.value),
            deferrals={
                (reason, outcome): deferrals.labels(subscription.value, reason, outcome)
                for reason in ("query_timeout", "processing_error")
                for outcome in ("saved", "skipped", "stale", "error")
            },
            timeout_saved=timeout_saved.labels(subscription.value),
            timeout_unsaved=timeout_unsaved.labels(subscription.value),
            skipped=skipped.labels(subscription.value),
            claim_timeouts=claim_timeouts.labels(subscription.value),
            hits=hits.labels(subscription.value),
            misses=misses.labels(subscription.value),
            expired=expired.labels(subscription.value),
            conflicts=conflicts.labels(subscription.value),
            depth=depth.labels(subscription.value),
            searches=searches.labels(subscription.value),
        )
        for subscription in (InboxSubscription.COMMAND, InboxSubscription.EVIDENCE)
    }
