# Attention Metric Specification & Analytics Results (`A01–A06`, `F11`, `F12`)

> **Implementation:** [gold_attention_metrics.py](../processing/spark/jobs/gold_attention_metrics.py) | [analyze_burst_sensitivity.py](../serving/analyze_burst_sensitivity.py)

---

## 1. Causal Baseline, Burst Detection & Episode Classification (`§5.1`, `F11`)

For every article `p` in language `l` at UTC hour `t`:

1. **Strict Causality (No Future Leakage):**
   - Lookback baseline window: `[t - L hours, t - 1h]`, strictly `< t`. Gold CLI defaults to `L=168`; the retained runner does not override it.
   - Observed support guard (`min_baseline_hours = 24`): hours with `< 24` preceding observed hours inside the configured window are skipped (prevents cold-start false positives).
   - Population mean `b(p, t)` and population std `s(p, t)` are computed over those observed causal baseline hours (`missing hours` skipped, never fabricated).
2. **Zero-Baseline Safe Scoring & Growth Ratio (`A03`):**
   - `z_score(p, t) = (x(p, t) - b(p, t)) / max(s(p, t), epsilon)` where **`epsilon = 10.0`** (prevents division-by-zero when a quiet page jumps from flat/zero baseline views).
   - `growth_ratio(p, t) = (x(p, t) + 1.0) / (b(p, t) + 1.0)`.
3. **Configured Burst Trigger Thresholds:**
   - `baseline_observed_hours >= 24` AND `hourly_views >= 100` (`min_views`) AND `z_score >= 3.0` AND `growth_ratio >= 2.0`.
4. **Episode Chaining & Mutually Exclusive Classification (`A04`):**
   - Consecutive burst hours with gap `<= 7200 s` (`<= 2h`) belong to the same episode (`episode_id = floor(episode_start_epoch / 3600)`).
   - `burst_duration_hours = floor((t - episode_start_epoch) / 3600) + 1`.
   - `episode_count`: distinct burst episodes for `(l, p)` inside causal trailing horizon `[t - 168h, t]` (`7 days`).
   - Classification priority (strictly causal):
     1. **`recurring`** if `episode_count >= 2`
     2. **`sustained`** if `burst_duration_hours >= 24`
     3. **`short_lived`** otherwise.

**Design Limitations:** High-volume baseline noise is floored at `epsilon=10.0`; `recurring` requires at least two episodes within a `168h` trailing horizon; and this metric captures statistical attention anomalies rather than claiming exogenous causal proof.

---

## 2. Sensitivity and interpretation

The [English](cloud-final/sensitivity_168h_en.csv) and [Vietnamese](cloud-final/sensitivity_168h_vi.csv) sweeps use the same 168-hour baseline as Gold. At the default thresholds the selected samples contain 3,317 burst hours in 754 episodes for EN and 181 hours in 85 episodes for VI. These counts measure sensitivity on selected pages. Without labelled events they cannot establish precision or recall.

![Threshold sensitivity](charts/a04_sensitivity.png)

A week of history covers daily cycles. The 24-observation minimum limits cold starts. Earlier spikes can inflate the baseline and mask sustained attention. The seven-day warm-up supplies baseline history, while a complete baseline plus recurrence history can require 336 hours.

## 3. Historical burst demonstration

Open the [archived dashboard](cloud-final/ui/archive_bursts.pdf) and compare the following [Gold observations](cloud-final/a06_historical_bursts.json). Elapsed duration includes tolerated gaps and can grow at later observations. Recurrence indicates repeated episodes within the lookback window.

| UTC in November 2026 | English article | Views | Baseline | Growth | Elapsed hours | Episodes | Label |
|---|---|---:|---:|---:|---:|---:|---|
| 13 Nov 11:00 | Piracy | 201,450 | 27.82 | 6,989.63× | 1 | 1 | short-lived |
| 17 Nov 07:00 | Crimean Bridge | 3,049 | 71.05 | 42.33× | 24 | 1 | sustained |
| 22 Nov 16:00 | Tom Jackson (American football, born 1951) | 60,847 | 11.17 | 4,998.67× | 1 | 2 | recurring |

The monthly total of 532,219 counts labelled article-hours. Gold assigns the labels in batch. The replay dashboard displays hourly traffic and top pages.

## 4. Traffic and concentration across editions

The [EN](cloud-final/query_suite_en.json) and [VI](cloud-final/query_suite_vi.json) query outputs cover 1–30 November 2026. Q01 and Q06 rank daily and hourly pages. Q02 averages by weekday because each occurs four or five times. Q05 divides each daily total by that edition’s monthly daily mean and multiplies by 100.

| Edition | Highest weekday mean | Top 10 share | Top 100 | Top 1,000 | Top 1% |
|---|---|---:|---:|---:|---:|
| EN | Sunday, 189.67M views | 3.04% | 5.11% | 10.98% | 64.46% |
| VI | Saturday, 1.36M views | 6.98% | 11.61% | 24.90% | 59.98% |

Q03 shows higher concentration among the first 1,000 pages in VI. The ranking reverses for the top percentile because the editions contain very different numbers of pages (16.07M EN and 1.42M VI). The weekly results describe this month only.

## Interpreting the November results

![Daily traffic and top-page shares](charts/attention.png)

Rebuild with [plot_attention.py](../scripts/plot_attention.py) using Matplotlib. Q02 and Q05 contain identical cross-edition rows in both exports. Use one copy. Q05 peaks at 109.26 in EN on 4 November and 189.69 in VI on 7 November. VI's remaining three Saturdays average 1,091,939 views, below Monday's 1,136,987. Summing mobile counts before dividing by monthly traffic gives 68.64% EN and 63.77% VI.

Q06 hourly maxima are Main_Page (419,618) and Lê Quốc Phong (6,094). Q01 daily maxima are Main_Page (4,611,618) and Trang Chính (62,426). Q04's 397 EN sustained hours span 100 episodes. Labels may change within an episode.

M0 remains the published detector. For 84 observations of 15 and 84 of 25 the deviation floor gives a score of 48 for 500. Replacing the oldest 15 by 500 raises the population deviation to 37.255. The next 120 scores only 2.607. Two consecutive missed hours can fragment a continuing episode. Delayed Mean–STD and Median–IQR are untested alternatives.
