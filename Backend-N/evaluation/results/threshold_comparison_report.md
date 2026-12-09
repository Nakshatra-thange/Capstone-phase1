# Threshold Sensitivity Comparison Report (Post-Hoc Analysis)

> **Scope notice:** All threshold rows below are **post-hoc sensitivity calculations** on the same 20,000-event evaluation run (`replay_rate200_tick10.json`). This report is **not** an independent validation, **not** completed threshold calibration, and does **not** change the live operational threshold (`3.0`).

## 1. Run Configuration & Headline Baseline

- **Dataset:** `darpa_eval_60000_79999.csv` / `darpa_eval_ground_truth_60000_79999.csv`
- **Events:** 20,000 (540 positives, 19,460 negatives, 10 ticks)
- **Ticking:** `replay` (rate=200 ev/s, tick_length=10 s, CMS=2000x5)
- **Configured operational threshold:** `3.0` (TP=538, FP=14,312, TN=5,148, FN=2, Precision=3.62%, Recall=99.63%, F1=6.99%, Accuracy=28.43%)
- **Event-level ROC-AUC:** `0.2794`
- **Alerts raised at configured threshold:** 14,850 / 20,000 (11,800 on edges with no earlier-tick history)

## 2. Post-Hoc Threshold Sensitivity Comparison Table

| Threshold | TP | FP | TN | FN | Total Alerts | Alert Rate | Precision | Recall | F1 | Accuracy | Specificity |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 539 | 15,508 | 3,952 | 1 | 16,047 | 80.23% | 0.0336 | 0.9981 | 0.0650 | 0.2245 | 0.2031 |
| **3 (operational)** | 538 | 14,312 | 5,148 | 2 | 14,850 | 74.25% | 0.0362 | 0.9963 | 0.0699 | 0.2843 | 0.2645 |
| 5 | 15 | 13,573 | 5,887 | 525 | 13,588 | 67.94% | 0.0011 | 0.0278 | 0.0021 | 0.2951 | 0.3025 |
| 10 | 14 | 12,131 | 7,329 | 526 | 12,145 | 60.72% | 0.0012 | 0.0259 | 0.0022 | 0.3671 | 0.3766 |
| 20 | 13 | 10,553 | 8,907 | 527 | 10,566 | 52.83% | 0.0012 | 0.0241 | 0.0023 | 0.4460 | 0.4577 |
| 50 | 10 | 7,733 | 11,727 | 530 | 7,743 | 38.71% | 0.0013 | 0.0185 | 0.0024 | 0.5868 | 0.6026 |
| 100 | 4 | 5,255 | 14,205 | 536 | 5,259 | 26.30% | 0.0008 | 0.0074 | 0.0014 | 0.7105 | 0.7300 |
| 200 | 0 | 2,986 | 16,474 | 540 | 2,986 | 14.93% | 0.0000 | 0.0000 | 0.0000 | 0.8237 | 0.8466 |
| 500 | 0 | 887 | 18,573 | 540 | 887 | 4.44% | 0.0000 | 0.0000 | 0.0000 | 0.9286 | 0.9544 |

## 3. Precision / Recall / F1 & Alert-Volume Plot

![Post-hoc threshold sensitivity plot](threshold_sensitivity_plot.svg)

## 4. Observed Trade-Off & Calibration Limitations

1. **False-positive reduction destroys recall on this slice:** Raising the threshold from `3` to `500` reduces false positives from `14,312` to `887`, but recall collapses immediately from `99.63%` (`538/540`) at threshold `3` to `2.78%` (`15/540`) at threshold `5`, and reaches `0.00%` (`0/540`) by threshold `200`.
2. **Why the cliff occurs between threshold 3 and 5:** For a previously unseen edge (`a = s = 1`), the base MIDAS formula evaluates to `t - 1`. In this replay-clock slice, 524 of the 540 attack events arrive in tick 4 (`t - 1 = 3.0`). Threshold `3.0` flags those unseen edges; threshold `5.0` misses nearly all of them while still flagging `13,573` repeated normal edges.
3. **No useful single-threshold operating point here:** Across the entire sweep, F1 never exceeds `0.0699` and event-level ROC-AUC is `0.2794` (< `0.5`, meaning normal events receive higher raw scores on average than attack events in this sample).
4. **Validation protocol requirement:** Do **not** pick a threshold as "optimal" from this post-hoc table. Proper calibration requires a separate, representative validation dataset (distinct from the held-out evaluation slice) and an explicitly chosen operational objective.
