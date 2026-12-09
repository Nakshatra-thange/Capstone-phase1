# Evaluation procedure and results

All numbers below were produced by `Backend-N/evaluation/run_evaluation.py` in this build and can be regenerated with the
commands in the README. Raw outputs: `Backend-N/evaluation/results/*.json|.md|_per_tick.csv`.

## Procedure

* **Data:** `darpa_eval_60000_79999.csv` (rows 60,000-79,999 of the DARPA edge stream) with aligned labels:
  20,000 events, **540 label-1** and 19,460 label-0 (per 2,000-event interval: 0, 0, 1, 524, 0, 0, 0, 0, 0, 15). 526 of the 1,632 distinct edges carry an attack label.
* **Scorer:** the same `MidasScorer` class used by the live consumer - current-tick CMS, cumulative CMS, 10 s ticks, CMS width 2000 x depth 5, threshold 3.0 (alert when `score >= 3.0`).
* **Ticks:** the headline run uses *replay-clock ticks*, exactly what `darpa_replayer.py` produces without `--preserve-timestamps`
  (timestamp = start + index // 200, so 2,000 events per 10 s tick, 10 ticks). Two further runs use the dataset's own timestamps.
* **Label isolation:** labels are read after each event is scored; they never enter the scorer (`tests/test_pipeline_core.py` checks that flipping every label leaves scores and alerts identical).
  No label or prediction was edited. Confusion counts are per event: *positive prediction* = `is_alert`.
* The threshold was **not tuned**. The sensitivity table is post-hoc and for discussion only.

## Headline result (replay-clock ticks, tick = 10 s, threshold 3.0)

| Setting | TP | FP | TN | FN | Precision | Recall | F1 | Accuracy |
|---|---|---|---|---|---|---|---|---|
| All 10 ticks | 538 | 14,312 | 5,148 | 2 | 0.0362 | 0.9963 | 0.0699 | 0.2843 |
| Excluding tick 1 | 538 | 14,312 | 3,148 | 2 | 0.0362 | 0.9963 | 0.0699 | 0.2048 |

Event-level ROC-AUC of the raw MIDAS score: **0.2794**. Alerts raised: 14,850 of 20,000 events (74%); 11,800 of them are on edges with no earlier-tick occurrence.

Per tick (TP / FP / TN / FN): t1 0/0/2000/0 - t2 0/1649/351/0 - t3 0/1782/217/1 - **t4 523/1176/300/1** - t5 0/1723/277/0 - t6 0/1732/268/0 - t7 0/1563/437/0 - t8 0/1586/414/0 - t9 0/1630/370/0 - t10 15/1471/514/0.

## Robustness runs (same data, same threshold 3.0)

| Ticking | Ticks | TP | FP | TN | FN | Precision | Recall | F1 | Accuracy | ROC-AUC |
|---|---|---|---|---|---|---|---|---|---|---|
| Replay clock, 200 ev/s, tick 10 s | 10 | 538 | 14,312 | 5,148 | 2 | 0.0362 | 0.9963 | 0.0699 | 0.2843 | 0.2794 |
| Dataset timestamps, tick 1 unit | 570 | 540 | 18,959 | 501 | 0 | 0.0277 | 1.0000 | 0.0539 | 0.0521 | 0.4136 |
| Dataset timestamps, tick 10 units | 57 | 540 | 17,439 | 2,021 | 0 | 0.0300 | 1.0000 | 0.0583 | 0.1281 | 0.2944 |

## Threshold sensitivity (replay-clock run; post-hoc, not a tuned result)

A standalone comparison table and dual-panel SVG plot generated directly from `Backend-N/evaluation/results/replay_rate200_tick10.json` (via `python -m evaluation.threshold_report`) are saved in:
* `Backend-N/evaluation/results/threshold_comparison_report.md`
* `Backend-N/evaluation/results/threshold_sensitivity_plot.svg`

These outputs are **post-hoc** sensitivity visualisations only — not independent validation or completed calibration — and the live operational threshold remains `3.0`.

| Threshold | TP | FP | FN | Precision | Recall | F1 |
|---|---|---|---|---|---|---|
| 1 | 539 | 15,508 | 1 | 0.0336 | 0.9981 | 0.0650 |
| **3 (configured)** | 538 | 14,312 | 2 | 0.0362 | 0.9963 | 0.0699 |
| 5 | 15 | 13,573 | 525 | 0.0011 | 0.0278 | 0.0021 |
| 10 | 14 | 12,131 | 526 | 0.0012 | 0.0259 | 0.0022 |
| 50 | 10 | 7,733 | 530 | 0.0013 | 0.0185 | 0.0024 |
| 200 | 0 | 2,986 | 540 | 0 | 0 | 0 |

## First-tick limitation

MIDAS compares the current tick with history. In tick 1 there is no history and the formula's denominator `(t - 1)` is zero, so
the implementation returns score 0 and **never alerts in tick 1** (here 2,000 of 20,000 events). Those events are all counted as TN by construction, which inflates accuracy and
would hide any attack in tick 1. This slice has no positives in tick 1, so recall is unaffected; the table above also gives the "excluding tick 1" view. The earlier 10,000-event run is not a meaningful evaluation for the same reason (both of its positives were in tick 1).

## Interpretation (what the numbers do and do not support)

1. **High recall is largely a threshold coincidence, not evidence of discrimination.** For an edge never seen before, a = s = 1 and the MIDAS score is exactly `t - 1`.
   With threshold 3.0 every new edge is therefore flagged from tick 4 on. All 538 true positives are edges with no earlier-tick history, and the attack burst arrives in tick 4. At threshold 5 recall collapses to 2.8%.
2. **Precision is very low** (3.6%) because ordinary DARPA traffic also contains many new and many repeated edges; 74% of all events are alerts.
3. **AUC below 0.5** means that, in this slice and setup, the raw score ranks normal events above attack events on average (mean score 101.7 for label 0 vs 4.9 for label 1; median 26.4 vs 3.0).
   We have not established why; plausible contributors are the cold start (the scorer starts with no history at row 60,000), heavily repeated benign edges, and the replay clock discarding the dataset's own time structure. We do not claim this reflects the MIDAS paper's published behaviour.
4. **Not a reproduction of the paper.** This is base MIDAS (no MIDAS-R / MIDAS-F), 10 s ticks, an operational threshold, MD5-based CMS, on a 20,000-row slice with only three attack timestamps. The paper ranks edges by score (AUC) rather than thresholding at 3.0, on the full dataset. Exact reproduction was not verified.
5. Evaluating on one 20,000-event slice with 540 positives concentrated in two intervals is a small, narrow sample; results may differ on other ranges.

## Evaluating what the live pipeline stored (untested in the build environment)

After a labelled replay, the `scores` table holds `label` and `is_alert` for every event. This query reproduces the confusion matrix
(restrict by `event_time` to the run; the table also contains one sanity row with NULL label):

```sql
SELECT SUM((is_alert AND label=1)::int) tp, SUM((is_alert AND label=0)::int) fp,
       SUM((NOT is_alert AND label=0)::int) tn, SUM((NOT is_alert AND label=1)::int) fn
FROM scores WHERE label IS NOT NULL;
```

The consumer terminal and the dashboard's Evaluation panel show the same counts computed in the consumer. Because the live replay uses wall-clock `start + index // rate`
timestamps, a live run on the same file at `--rate 200` should match the offline replay-clock result; this equivalence was **not** verified here because Docker/Kafka were unavailable.
