#!/usr/bin/env python3
"""Sensitivity analysis for causal Wikipedia attention burst detection & classification."""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import sys
from typing import Any

try:
    from serving.migrations import resolve_active_generation, validate_table_prefix
except ImportError:
    try:
        from migrations import resolve_active_generation, validate_table_prefix  # type: ignore[no-redef]
    except ImportError:
        resolve_active_generation = None  # type: ignore[assignment]
        validate_table_prefix = lambda p: p  # type: ignore[assignment]


def _to_epoch(value: Any) -> int:
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def evaluate_causal_bursts_python(
    hourly_rows: list[dict[str, Any]],
    *,
    lookback_hours: int = 48,
    min_baseline_hours: int = 24,
    min_views: int = 100,
    z_threshold: float = 3.0,
    ratio_threshold: float = 2.0,
    episode_horizon_hours: int = 168,
) -> list[dict[str, Any]]:
    """Causal burst detector & classifier matching `gold_attention_metrics.py`."""
    grouped: dict[tuple[str, str], list[tuple[int, int]]] = {}
    for row in hourly_rows:
        key = (str(row["language"]), str(row["page_title"]))
        grouped.setdefault(key, []).append((_to_epoch(row["event_hour"]), int(row["hourly_views"])))

    lookback_sec = int(lookback_hours) * 3600
    horizon_sec = int(episode_horizon_hours) * 3600
    results: list[dict[str, Any]] = []

    for (lang, title), series in sorted(grouped.items()):
        # Aggregate per hour epoch in case desktop+mobile were passed separately
        by_epoch: dict[int, int] = {}
        for ep, views in series:
            by_epoch[ep] = by_epoch.get(ep, 0) + views
        ordered = sorted(by_epoch.items(), key=lambda x: x[0])

        bursts: list[dict[str, Any]] = []
        for idx, (epoch, views) in enumerate(ordered):
            baseline_vals = [
                v for prev_ep, v in ordered[:idx]
                if epoch - lookback_sec <= prev_ep <= epoch - 3600
            ]
            obs_hours = len(baseline_vals)
            mean_val = (sum(baseline_vals) / obs_hours) if obs_hours > 0 else 0.0
            if obs_hours > 0:
                var_val = sum((v - mean_val) ** 2 for v in baseline_vals) / obs_hours
                std_val = math.sqrt(var_val)
            else:
                std_val = 0.0
            z_score = (views - mean_val) / max(std_val, 10.0)
            growth_ratio = (views + 1.0) / (mean_val + 1.0)
            if (
                obs_hours >= min_baseline_hours
                and views >= min_views
                and z_score >= z_threshold
                and growth_ratio >= ratio_threshold
            ):
                bursts.append(
                    {
                        "language": lang,
                        "page_title": title,
                        "event_epoch": epoch,
                        "hourly_views": views,
                        "baseline_mean": round(mean_val, 3),
                        "baseline_std": round(std_val, 3),
                        "z_score": round(z_score, 3),
                        "growth_ratio": round(growth_ratio, 3),
                    }
                )

        episode_seq = 0
        episode_start = 0
        episode_active = 0
        episode_starts: list[tuple[int, int]] = []
        prev_ep: int | None = None

        for b in bursts:
            ep = int(b["event_epoch"])
            if prev_ep is None or (ep - prev_ep) > 7200:
                episode_seq += 1
                episode_start = ep
                episode_active = 0
            episode_active += 1
            episode_starts.append((ep, episode_seq))

            in_horizon_seqs = {seq for ts, seq in episode_starts if ep - horizon_sec <= ts <= ep}
            episode_count = len(in_horizon_seqs)
            duration_hours = int((ep - episode_start) // 3600) + 1
            if episode_count >= 2:
                attention_type = "recurring"
            elif duration_hours >= 24:
                attention_type = "sustained"
            else:
                attention_type = "short_lived"

            b.update(
                {
                    "episode_id": episode_start // 3600,
                    "burst_duration_hours": duration_hours,
                    "burst_active_hours": episode_active,
                    "episode_count": episode_count,
                    "attention_type": attention_type,
                }
            )
            results.append(b)
            prev_ep = ep

    return results


def run_sensitivity_grid(
    hourly_rows: list[dict[str, Any]],
    *,
    z_thresholds: tuple[float, ...] = (2.5, 3.0, 4.0),
    ratio_thresholds: tuple[float, ...] = (1.5, 2.0, 3.0),
    min_views_list: tuple[int, ...] = (50, 100, 250),
    lookback_hours: int = 48,
    min_baseline_hours: int = 24,
    episode_horizon_hours: int = 168,
) -> list[dict[str, Any]]:
    """Sweep burst detection thresholds and summarize class counts and shares."""
    summary_rows: list[dict[str, Any]] = []
    for z_thr in z_thresholds:
        for r_thr in ratio_thresholds:
            for min_v in min_views_list:
                bursts = evaluate_causal_bursts_python(
                    hourly_rows,
                    lookback_hours=lookback_hours,
                    min_baseline_hours=min_baseline_hours,
                    min_views=min_v,
                    z_threshold=z_thr,
                    ratio_threshold=r_thr,
                    episode_horizon_hours=episode_horizon_hours,
                )
                total = len(bursts)
                unique_eps = len({(b["language"], b["page_title"], b["episode_id"]) for b in bursts})
                short_cnt = sum(1 for b in bursts if b["attention_type"] == "short_lived")
                sust_cnt = sum(1 for b in bursts if b["attention_type"] == "sustained")
                rec_cnt = sum(1 for b in bursts if b["attention_type"] == "recurring")
                denom = max(total, 1)
                summary_rows.append(
                    {
                        "lookback_hours": int(lookback_hours),
                        "min_baseline_hours": int(min_baseline_hours),
                        "z_threshold": float(z_thr),
                        "ratio_threshold": float(r_thr),
                        "min_views": int(min_v),
                        "burst_hours": total,
                        "distinct_episodes": unique_eps,
                        "short_lived_count": short_cnt,
                        "sustained_count": sust_cnt,
                        "recurring_count": rec_cnt,
                        "short_lived_share": round(short_cnt / denom, 4),
                        "sustained_share": round(sust_cnt / denom, 4),
                        "recurring_share": round(rec_cnt / denom, 4),
                    }
                )
    return summary_rows


def build_synthetic_demo_series() -> list[dict[str, Any]]:
    """Create a deterministic multi-day synthetic hourly series covering all 3 attention classes."""
    rows: list[dict[str, Any]] = []
    base = datetime(2026, 11, 1, 0, tzinfo=timezone.utc)
    pages = ["Short_Spike_Page", "Sustained_Event_Page", "Recurring_Topic_Page"]
    for h in range(96):
        ts = base + timedelta(hours=h)
        for p in pages:
            views = 20
            if p == "Short_Spike_Page" and h in (40, 41):
                views = 400
            elif p == "Sustained_Event_Page" and 40 <= h <= 65:
                views = int(1200 * (1.35 ** (h - 40)))
            elif p == "Recurring_Topic_Page" and h in (40, 41, 60, 61):
                views = 800
            rows.append({"event_hour": ts, "language": "en", "page_title": p, "hourly_views": views})
    return rows


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture-demo", action="store_true", help="Run on deterministic synthetic series without ClickHouse")
    parser.add_argument("--ch-host", default="clickhouse", help="ClickHouse host (if querying live table)")
    parser.add_argument("--ch-port", type=int, default=8123, help="ClickHouse HTTP port")
    parser.add_argument("--ch-user", default="wiki_obs", help="ClickHouse username")
    parser.add_argument("--ch-password", default="", help="ClickHouse password")
    parser.add_argument("--database", default="wiki_obs", help="ClickHouse database")
    parser.add_argument("--language", default="en", choices=["en", "vi"], help="Target language filter for live mode")
    parser.add_argument("--limit-pages", type=int, default=200, help="Max candidate bursting pages to fetch in live mode")
    parser.add_argument("--lookback-hours", type=int, default=48, help="Causal lookback window hours")
    parser.add_argument("--min-baseline-hours", type=int, default=24, help="Minimum observed baseline hours")
    parser.add_argument("--output-json", default="", help="Optional JSON output file")
    parser.add_argument("--output-csv", default="", help="Optional CSV output file")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.fixture_demo:
        hourly_rows = build_synthetic_demo_series()
    else:
        import clickhouse_connect

        client = clickhouse_connect.get_client(
            host=args.ch_host,
            port=args.ch_port,
            username=args.ch_user,
            password=args.ch_password,
            database=args.database,
        )
        prefix = ""
        if resolve_active_generation is not None:
            active = resolve_active_generation(client, database=args.database)
            if active is not None:
                prefix = validate_table_prefix(active["table_prefix"])
        bursts_tbl = f"{args.database}.{prefix}gold_attention_bursts"
        res = client.query(
            f"""
            SELECT event_hour, language, page_title, hourly_views
            FROM {bursts_tbl}
            WHERE language = %(lang)s
              AND page_title IN (
                  SELECT page_title
                  FROM {bursts_tbl}
                  WHERE language = %(lang)s
                  GROUP BY page_title
                  ORDER BY max(z_score) DESC
                  LIMIT %(lim)s
              )
            ORDER BY page_title, event_hour
            """,
            parameters={"lang": args.language, "lim": args.limit_pages},
        )
        hourly_rows = [
            {"event_hour": r[0], "language": r[1], "page_title": r[2], "hourly_views": int(r[3])}
            for r in res.result_rows
        ]

    grid = run_sensitivity_grid(
        hourly_rows,
        lookback_hours=args.lookback_hours,
        min_baseline_hours=args.min_baseline_hours,
    )

    if args.output_json:
        p = Path(args.output_json)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps({"rows": grid}, indent=2) + "\n", encoding="utf-8")

    if args.output_csv and grid:
        p = Path(args.output_csv)
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(grid[0].keys()))
            writer.writeheader()
            writer.writerows(grid)

    print("| z_thr | ratio_thr | min_views | burst_hours | episodes | short | sustained | recurring |")
    print("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for row in grid:
        print(
            f"| {row['z_threshold']:.1f} | {row['ratio_threshold']:.1f} | {row['min_views']} | "
            f"{row['burst_hours']} | {row['distinct_episodes']} | {row['short_lived_count']} | "
            f"{row['sustained_count']} | {row['recurring_count']} |"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
