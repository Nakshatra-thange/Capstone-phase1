"""
StreamGuard - offline evaluation of the MIDAS scorer against ground truth.

Uses the SAME MidasScorer class as the live consumer. Labels are read only
AFTER each event is scored and are used only to count TP/FP/TN/FN; they never
influence scores or alerts. No labels or predictions are altered.

Two ways of assigning ticks are supported:
  --tick-mode replay   (default) timestamp = base + index // rate. This is exactly
                       what darpa_replayer.py does without --preserve-timestamps,
                       so it reproduces what the live dashboard pipeline sees
                       (rate 200 ev/s x 10 s ticks = 2,000 events per tick).
  --tick-mode dataset  use the dataset's own timestamp column (what
                       --preserve-timestamps sends; closer to the MIDAS paper,
                       where a tick is one dataset time unit).

Usage (from Backend-N):
  python -m evaluation.run_evaluation \
      --events data/darpa_eval_60000_79999.csv \
      --labels data/darpa_eval_ground_truth_60000_79999.csv \
      --out evaluation/results/replay_rate200_tick10
"""
import argparse
import csv
import json
import os
import sys
from collections import defaultdict

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from algorithm.midas_scorer import MidasScorer  # noqa: E402

BASE_TS = 1_800_000_000


def read_rows(path):
    with open(path, newline="") as f:
        return [r for r in csv.reader(f) if r]


def metrics(tp, fp, tn, fn):
    n = tp + fp + tn + fn
    p = tp / (tp + fp) if tp + fp else None
    r = tp / (tp + fn) if tp + fn else None
    f1 = 2 * p * r / (p + r) if p and r else (0.0 if p is not None and r is not None else None)
    return {"tp": tp, "fp": fp, "tn": tn, "fn": fn, "n": n,
            "precision": p, "recall": r, "f1": f1,
            "accuracy": (tp + tn) / n if n else None,
            "specificity": tn / (tn + fp) if tn + fp else None}


def roc_auc(scores, labels):
    """Rank-based ROC-AUC with tie handling (Mann-Whitney U). None if one class is missing."""
    pos = sum(labels)
    neg = len(labels) - pos
    if not pos or not neg:
        return None
    order = sorted(range(len(scores)), key=lambda i: scores[i])
    ranks = [0.0] * len(scores)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and scores[order[j + 1]] == scores[order[i]]:
            j += 1
        avg = (i + j) / 2 + 1
        for k in range(i, j + 1):
            ranks[order[k]] = avg
        i = j + 1
    rank_sum_pos = sum(r for r, l in zip(ranks, labels) if l)
    return (rank_sum_pos - pos * (pos + 1) / 2) / (pos * neg)


def run(events, labels, tick_mode, rate, tick_length, threshold, width, depth):
    scorer = MidasScorer(tick_length, width, depth, anomaly_threshold=threshold)
    outs = []
    for i, (row, lab) in enumerate(zip(events, labels)):
        ts = BASE_TS + i // rate if tick_mode == "replay" else int(float(row[2]))
        o = scorer.score_edge(row[0], row[1], ts)   # label NOT passed to the scorer
        outs.append((o["tick"], o["anomaly_score"], o["is_alert"], int(lab), o["previous_count"], o["current_count"]))
    return outs


def confusion(outs, thr=None, skip_tick1=False):
    tp = fp = tn = fn = 0
    for tick, score, alert, lab, *_ in outs:
        if skip_tick1 and tick == 1:
            continue
        pred = alert if thr is None else score >= thr
        if pred:
            tp += lab == 1; fp += lab == 0
        else:
            fn += lab == 1; tn += lab == 0
    return tp, fp, tn, fn


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", required=True)
    ap.add_argument("--labels", required=True)
    ap.add_argument("--tick-mode", choices=("replay", "dataset"), default="replay")
    ap.add_argument("--rate", type=int, default=200, help="replay events/sec (replay mode)")
    ap.add_argument("--tick-length", type=int, default=10)
    ap.add_argument("--threshold", type=float, default=3.0)
    ap.add_argument("--width", type=int, default=2000)
    ap.add_argument("--depth", type=int, default=5)
    ap.add_argument("--out", required=True, help="output path prefix (writes .json, _per_tick.csv, .md)")
    a = ap.parse_args()

    events, lab_rows = read_rows(a.events), read_rows(a.labels)
    if len(events) != len(lab_rows):
        raise SystemExit(f"event/label length mismatch: {len(events)} vs {len(lab_rows)}")
    labels = [int(r[-1]) for r in lab_rows]
    outs = run(events, labels, a.tick_mode, a.rate, a.tick_length, a.threshold, a.width, a.depth)

    main_m = metrics(*confusion(outs))
    no_t1 = metrics(*confusion(outs, skip_tick1=True))
    auc = roc_auc([o[1] for o in outs], labels)
    per_tick = defaultdict(lambda: [0, 0, 0, 0, 0])  # tp fp tn fn pos
    for tick, score, alert, lab, *_ in outs:
        i = (0 if lab else 1) if alert else (3 if lab else 2)
        per_tick[tick][i] += 1
        per_tick[tick][4] += lab
    alerts = [o for o in outs if o[2]]
    unseen_alerts = sum(1 for o in alerts if o[4] == 0)   # edge had no earlier-tick occurrence
    sens = []
    for thr in (1, 3, 5, 10, 20, 50, 100, 200, 500):
        m = metrics(*confusion(outs, thr=thr))
        sens.append({"threshold": thr, **m})

    result = {
        "config": {"events_file": os.path.basename(a.events), "labels_file": os.path.basename(a.labels),
                   "tick_mode": a.tick_mode, "replay_rate": a.rate if a.tick_mode == "replay" else None,
                   "tick_length": a.tick_length, "threshold": a.threshold,
                   "cms_width": a.width, "cms_depth": a.depth},
        "dataset": {"events": len(outs), "positives": sum(labels), "negatives": len(labels) - sum(labels),
                    "ticks": max(o[0] for o in outs)},
        "overall_at_configured_threshold": main_m,
        "overall_excluding_tick1": no_t1,
        "roc_auc_event_level": auc,
        "alerts_total": len(alerts),
        "alerts_on_edges_without_prior_history": unseen_alerts,
        "threshold_sensitivity_(post-hoc, not used for the headline result)": sens,
        "per_tick": {str(t): dict(zip(("tp", "fp", "tn", "fn", "positives"), v)) for t, v in sorted(per_tick.items())},
    }
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    with open(a.out + ".json", "w") as f:
        json.dump(result, f, indent=2)
    with open(a.out + "_per_tick.csv", "w", newline="") as f:
        w = csv.writer(f); w.writerow(["tick", "tp", "fp", "tn", "fn", "positives"])
        for t, v in sorted(per_tick.items()):
            w.writerow([t, *v])

    def pct(x): return "n/a" if x is None else f"{x:.4f}"
    lines = [f"# Evaluation: {a.tick_mode} ticks, tick={a.tick_length}, threshold={a.threshold}", "",
             f"Events {len(outs)} (positives {sum(labels)}, negatives {len(labels) - sum(labels)}), ticks {result['dataset']['ticks']}", "",
             "| Setting | TP | FP | TN | FN | Precision | Recall | F1 | Accuracy |", "|---|---|---|---|---|---|---|---|---|"]
    for name, m in (("All ticks", main_m), ("Excluding tick 1", no_t1)):
        lines.append(f"| {name} | {m['tp']} | {m['fp']} | {m['tn']} | {m['fn']} | {pct(m['precision'])} | {pct(m['recall'])} | {pct(m['f1'])} | {pct(m['accuracy'])} |")
    lines += ["", f"ROC-AUC (event-level score): {pct(auc)}",
              f"Alerts: {len(alerts)}; of which on edges with no earlier-tick occurrence: {unseen_alerts}", "",
              "| Tick | TP | FP | TN | FN | Positives |", "|---|---|---|---|---|---|"]
    for t, v in sorted(per_tick.items()):
        lines.append(f"| {t} | " + " | ".join(map(str, v)) + " |")
    with open(a.out + ".md", "w") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
