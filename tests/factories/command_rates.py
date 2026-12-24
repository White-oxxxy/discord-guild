import json
from pathlib import Path
from uuid import UUID


def report_rates(
    path: Path,
    series: int,
    rate: int,
    locked: bool,
    origin: float,
    commits: dict[UUID, float],
    records: dict[tuple[str, UUID], tuple[float, float]],
) -> None:
    end = origin + 24
    assert len(commits) == 24 * rate
    stages = []
    pauses = []
    empty = []
    for line in path.read_text().splitlines():
        parts = line.split()
        if len(parts) < 2 or parts[1] != "command":
            continue

        if parts[0] == "stage":
            identity = UUID(parts[2])
            if identity not in commits:
                continue

            start, final, entered, before, after, marked, done = map(float, parts[3:10])
            retries = int(parts[10]) - 1
            stages.append(
                [
                    (done - commits[identity]) * 1000,
                    (done - start) * 1000,
                    (final - start) * 1000 if retries else 0,
                    (entered - final) * 1000,
                    (after - before) * 1000,
                    (before - entered + marked - after) * 1000,
                    (done - marked) * 1000,
                    retries,
                ]
            )
        elif parts[0] in ("pause", "empty"):
            start, done = map(float, parts[2:4])
            overlap = min(done, end) - max(start, origin)
            if overlap > 0:
                (pauses if parts[0] == "pause" else empty).append(overlap * 1000)

    assert len(stages) == len(commits)
    depth = []
    age = []
    for second in range(1, 25):
        now = origin + second
        pending = [
            commit
            for identity, commit in commits.items()
            if commit <= now < records["command", identity][1]
        ]
        depth.append(len(pending))
        age.append(round(1000 * (now - min(pending, default=now)), 2))

    data = {
        "series": series,
        "rate": rate,
        "locked": locked,
        "lag": [
            round(1000 * (value - origin - i / rate), 2)
            for i, value in enumerate(commits.values())
        ],
        "depth": depth,
        "age": age,
        "pause": pauses,
        "empty": empty,
        "completed": sum(records["command", key][1] <= end for key in commits),
        "stages": [[round(v, 3) for v in sample] for sample in stages],
    }
    print("phase=rates " + json.dumps(data, separators=(",", ":")), flush=True)
