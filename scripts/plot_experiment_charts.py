#!/usr/bin/env python3
"""Reproducible SVG chart generator for Wikipedia Attention Observatory experiments (E01-E04)."""
from __future__ import annotations

import argparse
import csv
import html
import json
from pathlib import Path
from typing import Any


def _svg_bar_chart(
    title: str,
    y_label: str,
    series: list[tuple[str, float, str]],
    width: int = 760,
    height: int = 420,
) -> str:
    """Render a self-contained SVG vertical bar chart using only Python stdlib."""
    margin_l, margin_r, margin_t, margin_b = 75, 30, 55, 85
    plot_w = width - margin_l - margin_r
    plot_h = height - margin_t - margin_b
    max_val = max((v for _, v, _ in series), default=1.0)
    if max_val <= 0:
        max_val = 1.0

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" style="background:#ffffff;font-family:sans-serif">',
        f'<text x="{width // 2}" y="28" text-anchor="middle" font-size="16" font-weight="bold" fill="#111827">{html.escape(title)}</text>',
        f'<text x="18" y="{margin_t + plot_h // 2}" text-anchor="middle" font-size="12" fill="#374151" transform="rotate(-90 18 {margin_t + plot_h // 2})">{html.escape(y_label)}</text>',
        f'<line x1="{margin_l}" y1="{margin_t}" x2="{margin_l}" y2="{margin_t + plot_h}" stroke="#4b5563" stroke-width="1.5"/>',
        f'<line x1="{margin_l}" y1="{margin_t + plot_h}" x2="{margin_l + plot_w}" y2="{margin_t + plot_h}" stroke="#4b5563" stroke-width="1.5"/>',
    ]

    for tick in range(5):
        frac = tick / 4.0
        y = margin_t + plot_h - frac * plot_h
        val = max_val * frac
        parts.append(f'<line x1="{margin_l}" y1="{y:.1f}" x2="{margin_l + plot_w}" y2="{y:.1f}" stroke="#e5e7eb" stroke-width="1"/>')
        parts.append(f'<text x="{margin_l - 8}" y="{y + 4:.1f}" text-anchor="end" font-size="11" fill="#4b5563">{val:.1f}</text>')

    n = max(len(series), 1)
    slot_w = plot_w / n
    bar_w = max(16.0, slot_w * 0.58)
    for idx, (label, val, color) in enumerate(series):
        cx = margin_l + (idx + 0.5) * slot_w
        bar_h = (max(0.0, val) / max_val) * plot_h
        x = cx - bar_w / 2.0
        y = margin_t + plot_h - bar_h
        parts.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{bar_w:.1f}" height="{bar_h:.1f}" fill="{color}" rx="3"/>')
        parts.append(f'<text x="{cx:.1f}" y="{max(margin_t + 12, y - 6):.1f}" text-anchor="middle" font-size="11" fill="#111827">{val:.2f}</text>')
        parts.append(f'<text x="{cx:.1f}" y="{margin_t + plot_h + 22}" text-anchor="middle" font-size="11" fill="#1f2937">{html.escape(label)}</text>')

    parts.append("</svg>")
    return "\n".join(parts) + "\n"


def _try_float(v: Any) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def generate_charts(results_dir: Path, out_dir: Path) -> dict[str, Any]:
    """Scan `results_dir` for experiment outputs and write standalone SVG charts into `out_dir`."""
    out_dir.mkdir(parents=True, exist_ok=True)
    generated: list[dict[str, str]] = []

    # E01: Raw/detail vs Preagg
    e01_json = results_dir / "e01_raw_vs_preagg.json"
    if e01_json.exists():
        data = json.loads(e01_json.read_text(encoding="utf-8"))
        bars: list[tuple[str, float, str]] = []
        se = data.get("same_engine") or {}
        if se:
            bars.append(("Detail (med ms)", float(se.get("detail_median_ms", 0.0)), "#dc2626"))
            bars.append(("Preagg (med ms)", float(se.get("preagg_median_ms", 0.0)), "#2563eb"))
        for r in data.get("raw_vs_preagg") or []:
            bars.append((f"{r['query']} CH", float(r.get("ch_warm_ms", 0.0)), "#059669"))
        if bars:
            p = out_dir / "e01_raw_vs_preagg.svg"
            p.write_text(_svg_bar_chart("E01 Detail vs Preaggregated Query Latency", "Latency (ms)", bars), encoding="utf-8")
            generated.append({"experiment": "E01", "chart": p.name})

    # E02: Storage Layout
    e02_json = results_dir / "storage_layout.json"
    if e02_json.exists():
        data = json.loads(e02_json.read_text(encoding="utf-8"))
        bars = [
            (f"{row['label']} (vi)", float(row.get("q1_vi_ms", 0.0)), "#2563eb" if row["label"] == "day_lang" else "#ea580c")
            for row in (data.get("layouts") or [])
        ]
        if bars:
            p = out_dir / "e02_storage_layout.svg"
            p.write_text(_svg_bar_chart("E02 Storage Layout Pruned Query Latency", "Median Latency (ms)", bars), encoding="utf-8")
            generated.append({"experiment": "E02", "chart": p.name})

    # E03: Batch Scale-out
    for name in ("batch_scaleout_distributed.csv", "batch_scaleout.csv"):
        scale_csv = results_dir / name
        if scale_csv.exists():
            with scale_csv.open(encoding="utf-8") as fh:
                rows = list(csv.DictReader(fh))
            bars = []
            for r in rows:
                sec = _try_float(r.get("elapsed_seconds"))
                if sec is not None:
                    label = f"{r.get('executors') or r.get('cores')}w"
                    bars.append((label, sec, "#2563eb"))
            if bars:
                p = out_dir / "e03_batch_scaleout.svg"
                p.write_text(_svg_bar_chart("E03 Batch Scale-Out Runtime", "Elapsed Seconds", bars), encoding="utf-8")
                generated.append({"experiment": "E03", "chart": p.name})
            break

    # E04: Streaming Rate
    rate_csv = results_dir / "streaming_rate.csv"
    if rate_csv.exists():
        with rate_csv.open(encoding="utf-8") as fh:
            rows = list(csv.DictReader(fh))
        bars = []
        for r in rows:
            dur = _try_float(r.get("duration_ms"))
            if dur is not None:
                behind = str(r.get("falling_behind", "")).lower() == "true"
                bars.append((f"b{r.get('batch_id', '?')}", dur, "#dc2626" if behind else "#059669"))
        if bars:
            p = out_dir / "e04_streaming_rate.svg"
            p.write_text(_svg_bar_chart("E04 Streaming Micro-Batch Duration", "Duration (ms)", bars), encoding="utf-8")
            generated.append({"experiment": "E04", "chart": p.name})

    # E05: Streaming Recovery
    e05_json = results_dir / "e05_recovery.json"
    if e05_json.exists():
        data = json.loads(e05_json.read_text(encoding="utf-8"))
        bars = []
        rec_s = _try_float(data.get("recovery_seconds"))
        cat_s = _try_float(data.get("catchup_seconds"))
        if rec_s is not None:
            bars.append(("Recovery (s)", rec_s, "#ea580c"))
        if cat_s is not None:
            bars.append(("Catch-up (s)", cat_s, "#2563eb"))
        if bars:
            p = out_dir / "e05_recovery.svg"
            p.write_text(_svg_bar_chart("E05 Fault Injection Recovery Time", "Seconds", bars), encoding="utf-8")
            generated.append({"experiment": "E05", "chart": p.name})

    # E06: Volume Scaling
    vol_csv = results_dir / "volume_scaling.csv"
    if vol_csv.exists():
        with vol_csv.open(encoding="utf-8") as fh:
            rows = list(csv.DictReader(fh))
        bars = []
        for r in rows:
            sec = _try_float(r.get("elapsed_seconds"))
            if sec is not None:
                bars.append((r.get("window_label") or f"{r.get('days', '?')}d", sec, "#7c3aed"))
        if bars:
            p = out_dir / "e06_volume_scaling.svg"
            p.write_text(_svg_bar_chart("E06 Multi-Volume Batch Scaling", "Elapsed Seconds", bars), encoding="utf-8")
            generated.append({"experiment": "E06", "chart": p.name})

    # O02 / O06: Compute Optimization (AQE & Shuffle Partitions)
    opt_json = results_dir / "compute_optimization.json"
    if opt_json.exists():
        data = json.loads(opt_json.read_text(encoding="utf-8"))
        bars = []
        for row in data.get("configs") or []:
            med = _try_float(row.get("median_ms"))
            if med is not None:
                aqe = bool(row.get("aqe_enabled"))
                label = f"{'AQE' if aqe else 'NoAQE'}-p{row.get('shuffle_partitions')}"
                bars.append((label, med, "#059669" if aqe else "#6b7280"))
        if bars:
            p = out_dir / "o02_o06_compute_optimization.svg"
            p.write_text(_svg_bar_chart("O02/O06 AQE & Shuffle Partitions Latency", "Median Latency (ms)", bars), encoding="utf-8")
            generated.append({"experiment": "O02_O06", "chart": p.name})

    manifest = {"results_dir": str(results_dir), "out_dir": str(out_dir), "charts": generated}
    (out_dir / "charts_manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", required=True, type=Path, help="Directory with E01-E04 CSV/JSON results")
    parser.add_argument("--out-dir", required=True, type=Path, help="Output directory for generated SVG charts")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    manifest = generate_charts(args.results_dir, args.out_dir)
    print(json.dumps(manifest, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
