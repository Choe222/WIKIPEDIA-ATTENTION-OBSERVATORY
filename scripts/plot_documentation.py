#!/usr/bin/env python3
"""Render saved experiment evidence only; never contact cloud services."""
import argparse
import csv
import hashlib
import json
import statistics
from pathlib import Path



def scaleout_summary(rows):
    groups = {}
    for row in rows:
        groups.setdefault(int(row['executors']), []).append(float(row['elapsed_seconds']))
    baseline = statistics.median(groups[1])
    return [(n, values, statistics.median(values), baseline / statistics.median(values),
             baseline / (n * statistics.median(values))) for n, values in sorted(groups.items())]


def main():
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--results-dir', required=True, type=Path)
    parser.add_argument('--cloud-final-dir', type=Path, default=None)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    out = root / 'docs/charts'
    out.mkdir(parents=True, exist_ok=True)
    inputs = {}

    def read(name):
        path = args.results_dir / name
        inputs[name] = hashlib.sha256(path.read_bytes()).hexdigest()
        if path.suffix == '.csv':
            with path.open() as handle:
                return list(csv.DictReader(handle))
        return json.loads(path.read_text())

    def read_first(names):
        for name in names:
            if (args.results_dir / name).exists():
                return name, read(name)
        raise FileNotFoundError(f"None of {names} found in {args.results_dir}")

    plt.rcParams.update({'font.size': 11, 'axes.spines.top': False,
                         'axes.spines.right': False, 'axes.grid': True,
                         'grid.alpha': .15, 'savefig.bbox': 'tight'})
    blue, orange = '#0072B2', '#E69F00'
    charts = []

    def save(fig, name):
        fig.tight_layout()
        fig.savefig(out / f'{name}.png', dpi=300)
        charts.append(name)
        plt.close(fig)

    data = read('e01_raw_vs_preagg.json')
    fig, axes = plt.subplots(1, 2, figsize=(11, 4))
    se = data['same_engine']
    axes[0].bar(['Detail', 'Preaggregated'], [se['detail_median_ms'], se['preagg_median_ms']], color=[orange, blue])
    axes[0].set(title='E01: same engine, matching results', ylabel='Median latency (ms)')
    for i, row in enumerate(data['raw_vs_preagg']):
        axes[1].bar(i-.18, row['raw_warm_ms'], .35, color=orange, label='Raw' if i == 0 else None)
        axes[1].bar(i+.18, row['ch_warm_ms'], .35, color=blue, label='ClickHouse' if i == 0 else None)
    axes[1].set(yscale='log', ylabel='Warm latency (ms, log scale)', title='Cross-engine comparison')
    axes[1].set_xticks(range(3), [f"Q{i+1}: {r['equivalence']}" for i, r in enumerate(data['raw_vs_preagg'])])
    axes[1].legend()
    save(fig, 'e01_raw_vs_preagg')

    rows = read('storage_layout.json')['layouts']
    fig, axes = plt.subplots(1, 2, figsize=(10, 4))
    for ax, metric, title in zip(axes, ['q1_vi_samples_ms', 'q2_full_samples_ms'], ['Vietnamese filter', 'All languages']):
        for i, row in enumerate(rows):
            samples = row[metric]
            med = statistics.median(samples)
            ax.errorbar(i, med, yerr=[[med-min(samples)], [max(samples)-med]], fmt='o', capsize=5, color=[blue, orange][i])
            ax.scatter([i]*len(samples), samples, marker='x', color=[blue, orange][i])
        ax.set_xticks(range(len(rows)), [r['label'] for r in rows])
        ax.set(title=title, ylabel='Latency (ms); median and min/max', xlim=(-.5, 1.5))
    save(fig, 'e02_storage_layout')

    e03_name, e03_rows = read_first(['batch_scaleout_fixed_shuffle.csv', 'batch_scaleout_distributed.csv'])
    summary = scaleout_summary(e03_rows)
    fig, axes = plt.subplots(1, 2, figsize=(10, 4))
    for n, samples, med, speedup, efficiency in summary:
        axes[0].scatter([n]*len(samples), samples, color=blue, marker='x')
        axes[1].annotate(f'{speedup:.2f}x; eff {efficiency:.2f}', (n, speedup), xytext=(0, 9), textcoords='offset points', ha='left' if n == 1 else ('right' if n == 4 else 'center'), fontsize=9)
    ns = [r[0] for r in summary]
    axes[0].plot(ns, [r[2] for r in summary], 'o-', color=blue)
    axes[0].set(ylabel='Runtime (s)', title='E03: fixed shuffle=32 (all runs + median)')
    axes[1].plot(ns, [r[3] for r in summary], 'o-', color=blue, label='Median speedup')
    axes[1].plot(ns, ns, '--', color='gray', label='Ideal')
    axes[1].set(ylabel='Speedup vs 1-worker median', ylim=(0, 4.6), title='Multi-node speedup (S3 scan bound at 8h)')
    axes[1].legend()
    for ax in axes:
        ax.set_xticks(ns)
        ax.set_xlabel('Workers (4 vCPU/worker, fixed shuffle=32)' if 'fixed_shuffle' in e03_name else 'Workers')
    save(fig, 'e03_batch_scaleout')

    if (args.results_dir / 'e04_stages_meta.jsonl').exists() and (args.results_dir / 'e04_distributed_lag.jsonl').exists():
        meta_p = args.results_dir / 'e04_stages_meta.jsonl'
        lag_p = args.results_dir / 'e04_distributed_lag.jsonl'
        inputs['e04_stages_meta.jsonl'] = hashlib.sha256(meta_p.read_bytes()).hexdigest()
        inputs['e04_distributed_lag.jsonl'] = hashlib.sha256(lag_p.read_bytes()).hexdigest()
        stages = [json.loads(line) for line in meta_p.read_text().splitlines() if line.strip()]
        lags = [json.loads(line) for line in lag_p.read_text().splitlines() if line.strip()]
        fig, axes = plt.subplots(1, 2, figsize=(11, 4))
        t0 = lags[0]['ts'] if lags else 0.0
        for st_name, lbl, col in [('low_250', '250 ev/s', '#009E73'), ('mid_800', '800 ev/s', blue), ('over_3000', '3000 ev/s', orange)]:
            pts = [r for r in lags if r['stage'] == st_name]
            if pts:
                axes[0].plot([(r['ts'] - t0) / 60.0 for r in pts], [r['backlog'] for r in pts], label=lbl, color=col)
        axes[0].set(xlabel='Elapsed stage trace (min)', ylabel='Uncommitted Kafka backlog (events)', title='E04: Sustained rate backlog dynamics')
        axes[0].legend()
        x = range(len(stages))
        axes[1].bar([i - 0.18 for i in x], [s['producer_sec'] for s in stages], 0.35, color=blue, label='Replay duration (s)')
        axes[1].bar([i + 0.18 for i in x], [s['drain_sec'] for s in stages], 0.35, color=orange, label='Drain duration (s)')
        axes[1].set_xticks(list(x), [f"{s['target_rps']}/s\n({s['events']//1000}k)" for s in stages])
        axes[1].set(ylabel='Seconds', title='E04: Replay vs drain time across brackets')
        axes[1].legend()
        save(fig, 'e04_streaming_rate')
    else:
        data = read('e04_rate_analysis.json')
        rows = data['per_record_throughput_crossover']['batches']
        fig, axes = plt.subplots(1, 2, figsize=(10, 4))
        ids = [r['batch_id'] for r in rows]
        axes[0].bar(ids, [r['duration_ms']/1000 for r in rows], color=blue)
        axes[0].axhline(data['trigger_interval_seconds'], color=orange, linestyle='--', label='10s trigger')
        axes[0].set(ylabel='Total batch duration (s)', title='E04: all measured batches exceed trigger')
        axes[0].legend()
        for key, marker, color in [('input_rps', 'o', blue), ('processed_rps', 's', orange)]:
            axes[1].plot(ids, [r[key] for r in rows], marker=marker, color=color, label=key)
        axes[1].set(ylabel='Spark progress rate (records/s)', title='Transient observations, not capacity limit')
        axes[1].legend()
        for ax in axes:
            ax.set_xlabel('Micro-batch ID')
            ax.set_xticks(ids)
        save(fig, 'e04_streaming_rate')

    if (args.results_dir / 'e05_worker_recovery.json').exists():
        e05_items = []
        for k, lbl in [('worker', 'Worker Pod Kill\n(PASS 10k/10k)'), ('driver', 'Driver Kill\n(PASS 10k/10k)'), ('broker', 'Broker Loss RF=1\n(Pod ready; data lost)')]:
            if (args.results_dir / f'e05_{k}_recovery.json').exists():
                d = read(f'e05_{k}_recovery.json')
                e05_items.append((lbl, float(d['recovery_sec']), blue if int(d.get('verify_rc', 1)) == 0 else '#D55E00'))
        fig, ax = plt.subplots(figsize=(8, 4))
        ax.bar([i[0] for i in e05_items], [i[1] for i in e05_items], color=[i[2] for i in e05_items])
        for idx, (_, val, _) in enumerate(e05_items):
            ax.text(idx, val + 2.5, f'{val:.0f}s', ha='center', fontweight='bold')
        ax.set(title='E05 Isolated k3s Fault Recovery (Worker & Driver Exact-Once; Broker Limit)', ylabel='Seconds (fault -> recovery)', ylim=(0, max(i[1] for i in e05_items) * 1.2))
        save(fig, 'e05_recovery')
    else:
        data = read('e05_recovery.json')
        fig, ax = plt.subplots(figsize=(7, 4))
        ax.bar(['Fault to caught up', 'Restart to caught up'], [data['recovery_seconds'], data['catchup_seconds']], color=[blue, orange])
        ax.set(title='E05: one worker-kill + driver-restart trial', ylabel='Seconds (overlapping intervals)')
        save(fig, 'e05_recovery')

    _, rows = read_first(['volume_scaling_with_bytes.csv', 'volume_scaling.csv'])
    fig, ax = plt.subplots(figsize=(7.5, 4))
    hrs = [float(r['days'])*24 for r in rows]
    secs = [float(r['elapsed_seconds']) for r in rows]
    ax.plot(hrs, secs, 'o-', color=blue)
    for r, h, s in zip(rows, hrs, secs):
        gb = float(r.get('compressed_bytes', 0)) / (1024**3)
        lbl = f"{s:.0f}s ({gb:.2f} GiB)" if gb > 0 else f"{s:.0f}s"
        ax.annotate(lbl, (h, s), xytext=(0, 8), textcoords='offset points', ha='center', fontsize=9)
    ax.set(title='E06 Volume Scaling: 4 Workers (Sub-Linear S3-Scanned Runtime)', xlabel='Input window (hours)', ylabel='Runtime (s)', ylim=(0, max(secs) * 1.18))
    save(fig, 'e06_volume_scaling')

    rows = read('compute_optimization.json')['configs']
    fig, ax = plt.subplots(figsize=(9, 4))
    for i, row in enumerate(rows):
        med = row['median_ms']/1000
        samples = [v/1000 for v in row['samples_ms']]
        ax.errorbar(i, med, yerr=[[med-min(samples)], [max(samples)-med]], fmt='o', capsize=5, color=blue if row['aqe_enabled'] else orange)
    ax.set_xticks(range(len(rows)), [r['config_id'].replace('_', '\n') for r in rows])
    ax.set(title='AQE / shuffle partitions: median and observed min/max', ylabel='Latency (s)')
    save(fig, 'o02_o06_compute_optimization')

    cf_dir = args.cloud_final_dir or (root / 'docs/cloud-final')
    en_168 = cf_dir / 'sensitivity_168h_en.csv'
    vi_168 = cf_dir / 'sensitivity_168h_vi.csv'
    if en_168.exists() and vi_168.exists():
        def read_csv_path(path):
            inputs[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
            with path.open() as handle:
                return list(csv.DictReader(handle))

        rows_en = read_csv_path(en_168)
        rows_vi = read_csv_path(vi_168)
        en_obs = json.loads((cf_dir / 'sensitivity_168h_en.json').read_text()).get('observations', 'n/a') if (cf_dir / 'sensitivity_168h_en.json').exists() else 'n/a'
        vi_obs = json.loads((cf_dir / 'sensitivity_168h_vi.json').read_text()).get('observations', 'n/a') if (cf_dir / 'sensitivity_168h_vi.json').exists() else 'n/a'
        fig, axes = plt.subplots(2, 3, figsize=(11, 6), sharex=True)
        for r_idx, (lang_lbl, lrows) in enumerate([
            (f'EN (168h S3 raw, {en_obs} obs)', rows_en),
            (f'VI (168h S3 raw, {vi_obs} obs)', rows_vi),
        ]):
            for c_idx, minimum in enumerate([50, 100, 250]):
                ax = axes[r_idx][c_idx]
                for ratio, marker, color in [(1.5, 'o', blue), (2., 's', orange), (3., '^', '#009E73')]:
                    subset = sorted(
                        [r for r in lrows if int(r['min_views']) == minimum and float(r['ratio_threshold']) == ratio],
                        key=lambda r: float(r['z_threshold']),
                    )
                    ax.plot(
                        [float(r['z_threshold']) for r in subset],
                        [int(r['burst_hours']) for r in subset],
                        marker=marker,
                        color=color,
                        label=f'ratio >= {ratio}',
                    )
                if r_idx == 0:
                    ax.set_title(f'Minimum views = {minimum}')
                if r_idx == 1:
                    ax.set_xlabel('z threshold')
                if c_idx == 0:
                    ax.set_ylabel(f'{lang_lbl}\nBurst hours')
        axes[0][-1].legend()
        fig.suptitle('A04 Production 168h Baseline Sensitivity (2026-10-25..2026-11-15, S3 Raw)', y=1.01)
        save(fig, 'a04_sensitivity')
    else:
        rows = read('sensitivity.csv')
        fig, axes = plt.subplots(1, 3, figsize=(11, 3.5), sharey=True)
        for ax, minimum in zip(axes, [50, 100, 250]):
            for ratio, marker, color in [(1.5, 'o', blue), (2., 's', orange), (3., '^', '#009E73')]:
                subset = sorted([r for r in rows if int(r['min_views']) == minimum and float(r['ratio_threshold']) == ratio], key=lambda r: float(r['z_threshold']))
                ax.plot([float(r['z_threshold']) for r in subset], [int(r['burst_hours']) for r in subset], marker=marker, color=color, label=f'ratio ≥ {ratio}')
            ax.set(title=f'Minimum views = {minimum}', xlabel='z threshold')
        axes[0].set_ylabel('Detected burst hours (not recall)')
        axes[-1].legend()
        save(fig, 'a04_sensitivity')
    (out/'documentation_manifest.json').write_text(json.dumps({'run': args.results_dir.name, 'cloud_final_run': args.results_dir.name, 'input_sha256': inputs, 'charts': charts, 'scaleout_medians': [{'workers': n, 'seconds': med, 'speedup': speed, 'efficiency': eff} for n, _, med, speed, eff in summary]}, indent=2)+'\n')


if __name__ == '__main__':
    main()
