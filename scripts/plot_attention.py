"""Rebuild the November comparison using the archived query results offline."""
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

DOCS = Path(__file__).resolve().parents[1] / "docs"


def queries(lang):
    source = DOCS / "cloud-final" / f"query_suite_{lang}.json"
    data = json.loads(source.read_text())
    return {q["query"][:3]: q["rows"] for q in data["queries"]}


def main():
    suites = {lang: queries(lang) for lang in ("en", "vi")}
    daily = suites["en"]["q05"]
    if daily != suites["vi"]["q05"]:
        raise ValueError("Cross-edition results differ between query exports")
    fig, (trend, share) = plt.subplots(1, 2, figsize=(11, 3.6), width_ratios=[1.65, 1],
                                      layout="constrained")
    trend.axhline(100, color="#8899aa", linestyle=":")
    for i, (lang, color) in enumerate(zip(suites, ["#0072B2", "#D55E00"])):
        rows = sorted(row for row in daily if row[1] == lang)
        trend.plot([int(r[0][-2:]) for r in rows], [r[4] for r in rows],
                   color=color, marker="os"[i], markersize=4, label=lang.upper())
        bars = share.barh([j + (i - .5) * .37 for j in range(4)],
                          suites[lang]["q03"][0][2:], .34, color=color)
        share.bar_label(bars, fmt="%.2f", padding=3, fontsize=9)
    trend.set(xlabel="November 2026 · UTC day", ylabel="Edition mean = 100",
              xticks=[1, 7, 14, 21, 30])
    trend.legend(frameon=False, ncol=2)
    share.set(yticks=range(4), yticklabels=["10", "100", "1,000", "1%"],
              xlabel="Share of monthly views (%)", xlim=(0, 80))
    share.invert_yaxis()
    for ax, title in zip((trend, share), ("Daily traffic relative to each edition", "Top pages by edition")):
        ax.set_title(title, loc="left", weight="bold", pad=12)
        ax.spines[["top", "right"]].set_visible(False)
        ax.tick_params(length=0, pad=6)
    for ext in ("pdf", "png"):
        fig.savefig(DOCS / "charts" / f"attention.{ext}", dpi=300,
                    metadata={"CreationDate": None} if ext == "pdf" else {})
    plt.close(fig)


if __name__ == "__main__":
    main()
