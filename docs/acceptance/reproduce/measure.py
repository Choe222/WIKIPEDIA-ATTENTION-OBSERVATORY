"""Compute lag only at observed durable Spark commits, using real broker high watermarks."""

import json
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt

samples = [json.loads(line) for line in Path("lag.jsonl").read_text().splitlines()]
assert all(r["lag"] == sum(a - b for a, b in zip(r["end"], r["committed"])) >= 0 for r in samples)
fig, axs = plt.subplots(1, 2, figsize=(10.6, 3.7), layout="constrained")
summary = []
for i, ax in enumerate(axs, 1):
    stage = json.loads(Path(f"stage{i}.json").read_text())
    start, end = stage["start"], stage["end"]
    drained = next(r for r in samples if r["time"] >= end and r["lag"] == 0)
    series = [r for r in samples if start <= r["time"] <= drained["time"]]
    commits = [
        r for prev, r in zip(series, series[1:]) if prev["batch"] != r["batch"] and r["time"] <= end
    ]
    assert len(commits) >= 5
    rate = stage["effective_rate_eps"]
    slope = statistics.linear_regression(
        [r["time"] - start for r in commits], [r["lag"] for r in commits]
    ).slope
    item = dict(
        delivered=stage["delivered"],
        rate=rate,
        seconds=round(end - start, 2),
        commits_during_input=len(commits),
        lag_slope_eps=round(slope, 2),
        max_sampled_lag=max(r["lag"] for r in series),
        seconds_to_zero_after_producer=round(drained["time"] - end, 2),
    )
    summary.append(item)
    ax.plot(
        [r["time"] - start for r in series], [r["lag"] for r in series], color="#155776", linewidth=1.7
    )
    ax.scatter(
        [r["time"] - start for r in commits],
        [r["lag"] for r in commits],
        s=23,
        color="#b04c18",
        zorder=3,
    )
    ax.axvline(end - start, ls="--", color="#465566")
    ax.set(
        title=f"{rate:.0f} events/s  ·  {len(commits)} observed commits during input",
        xlabel="Seconds from producer start",
        ylabel="Uncommitted Kafka records",
        ylim=(0, None),
    )
    ax.grid(axis="y", alpha=0.25)
    ax.spines[["top", "right"]].set_visible(False)
print(summary)
Path("rate.json").write_text(json.dumps(summary, indent=2))
fig.savefig("lag.png", dpi=175)
