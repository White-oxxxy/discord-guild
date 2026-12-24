import json
from pathlib import Path
from uuid import UUID

type Interval = tuple[float, float]


def simultaneous_pauses(left: list[Interval], right: list[Interval]) -> list[Interval]:
    result = []
    index = 0
    for start, end in left:
        while index < len(right) and right[index][1] <= start:
            index += 1
        for position in range(index, len(right)):
            other_start, other_end = right[position]
            if other_start >= end:
                break
            result.append((max(start, other_start), min(end, other_end)))
    return result


def overlap_ms(intervals: list[Interval], start: float, end: float) -> float:
    return round(
        1000
        * sum(max(0, min(end, right) - max(start, left)) for left, right in intervals),
        3,
    )


def report_latency(
    paths: list[Path],
    series: int,
    split: bool,
    idle: int,
    origin: float,
    commits: dict[UUID, float],
    records: dict[tuple[str, UUID], tuple[float, float]],
) -> None:
    pauses: list[list[Interval]] = []
    activity: dict[str, list[Interval]] = {
        name: [] for name in ("pause", "empty", "retry", "claim", "processing")
    }
    slots = []
    checkouts = []
    commits_ms = []
    gaps = []
    for path in paths:
        intervals = []
        for line in path.read_text().splitlines():
            if line.startswith("pause command "):
                start, end = map(float, line.split()[2:])
                intervals.append((start, end))
                activity["pause"].append((start, end))
            elif line.startswith("empty command "):
                start, end = map(float, line.split()[2:4])
                activity["empty"].append((start, end))
            elif line.startswith("stage command "):
                fields = line.split()
                start, final, entered = map(float, fields[3:6])
                done = float(fields[9])
                if int(fields[10]) > 1:
                    activity["retry"].append((start, final))
                activity["claim"].append((final, entered))
                activity["processing"].append((entered, done))
            elif line.startswith("timing "):
                _, timestamp, raw = line.split(maxsplit=2)
                if float(timestamp) < origin:
                    continue
                slot, checkout, commit, gap = json.loads(raw)
                slots.extend(slot)
                checkouts.extend(checkout)
                commits_ms.extend(commit)
                gaps.extend(gap)
        pauses.append(intervals)

    assert len(pauses) == 2 and slots and checkouts and commits_ms and gaps
    for duration, commit, checkout in gaps:
        assert duration >= commit + checkout
        if split:
            assert commit > 0 and checkout > 0
        else:
            assert commit == checkout == 0

    both = simultaneous_pauses(*pauses)
    deliveries = []
    workers = []
    for identity, created in commits.items():
        entered, done = records["command", identity]
        asleep = overlap_ms(both, created, entered) / 1000
        busy = [overlap_ms(periods, created, entered) for periods in activity.values()]
        assert sum(busy) <= 2000 * max(0, entered - created) + 0.01
        workers.append(busy)
        deliveries.append(
            [
                round(1000 * value, 3)
                for value in (done - created, entered - created, asleep, done - entered)
            ]
        )

    data = {
        "series": series,
        "split": split,
        "idle": idle,
        "slots": slots,
        "checkout": checkouts,
        "commit": commits_ms,
        "gaps": gaps,
        "deliveries": deliveries,
        "workers": workers,
    }
    print("phase=latency " + json.dumps(data, separators=(",", ":")), flush=True)
