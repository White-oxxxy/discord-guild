import pytest

from tests.factories.inventory_cost.writer import Commit, summarize


def test_window_counts_finishes_and_includes_latency_of_last_started_write() -> None:
    commits = [
        Commit(start=0, finish=1, retries=1),
        Commit(start=1, finish=3, retries=2),
        Commit(start=3, finish=4, retries=0),
        Commit(start=4, finish=11, retries=1),
    ]

    result = summarize(commits, 2, 6)

    assert result.commits == 2
    assert result.retries == 2
    assert result.per_second == 0.5
    assert result.p50_ms == 1000
    assert result.p95_ms == 7000


@pytest.mark.parametrize(
    "commits",
    [
        [],
        [Commit(start=0, finish=3, retries=0)],
        [Commit(start=3, finish=8, retries=0)],
    ],
)
def test_incomplete_measurement_cannot_report_throughput(commits: list[Commit]) -> None:
    with pytest.raises(AssertionError, match="Export too short"):
        summarize(commits, 2, 6)
