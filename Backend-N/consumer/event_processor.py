"""
StreamGuard - event processing core (no Kafka / DB / network).

Wraps MidasScorer and keeps the running counters shown on the dashboard.
Ground-truth labels are NEVER passed to the scorer: the label is attached
to the result only after scoring and is used solely for the evaluation
counters (TP/FP/TN/FN), and never for top-anomalous rankings.
"""
from collections import OrderedDict
import time

from algorithm.midas_scorer import MidasScorer

DEFAULT_MAX_SUMMARY_ENTRIES = 2000
DEFAULT_TOP_K = 5


def _ratio(num, den):
    return round(num / den, 4) if den else None


def _record_alert_stat(store: OrderedDict, key, score: float, max_entries: int):
    """Update bounded LRU alert summary stats for one node or edge key."""
    if max_entries <= 0:
        return
    entry = store.get(key)
    if entry is not None:
        entry["count"] += 1
        entry["score_sum"] += score
        if score > entry["max_score"]:
            entry["max_score"] = score
        store.move_to_end(key)
        return

    if len(store) >= max_entries:
        store.popitem(last=False)
    store[key] = {
        "count": 1,
        "max_score": score,
        "score_sum": score,
    }


def _top_ranked_nodes(store: OrderedDict, limit: int):
    ranked = sorted(
        store.items(),
        key=lambda item: (-item[1]["count"], -item[1]["max_score"], item[0]),
    )[:limit]
    return [
        {
            "node": key,
            "alert_count": val["count"],
            "max_score": round(val["max_score"], 4),
            "avg_score": round(val["score_sum"] / val["count"], 4),
        }
        for key, val in ranked
    ]


def _top_ranked_edges(store: OrderedDict, limit: int):
    ranked = sorted(
        store.items(),
        key=lambda item: (-item[1]["count"], -item[1]["max_score"], item[0]),
    )[:limit]
    return [
        {
            "src": key[0],
            "dst": key[1],
            "alert_count": val["count"],
            "max_score": round(val["max_score"], 4),
            "avg_score": round(val["score_sum"] / val["count"], 4),
        }
        for key, val in ranked
    ]


class EventProcessor:
    def __init__(self, tick_length_seconds=10, anomaly_threshold=3.0, width=2000, depth=5,
                 max_summary_entries=DEFAULT_MAX_SUMMARY_ENTRIES, top_k=DEFAULT_TOP_K):
        self.scorer = MidasScorer(
            tick_length_seconds=tick_length_seconds,
            width=width,
            depth=depth,
            anomaly_threshold=anomaly_threshold,
        )
        self.tick_length_seconds = tick_length_seconds
        self.threshold = float(anomaly_threshold)
        self.max_summary_entries = max(0, int(max_summary_entries))
        self.top_k = max(1, int(top_k))
        self.events = 0
        self.alerts = 0
        self.tp = self.fp = self.tn = self.fn = 0
        self.started = None
        self.last_event = None
        self._alert_nodes = OrderedDict()
        self._alert_edges = OrderedDict()

    def process(self, raw: dict) -> dict:
        """Score one raw event {src, dst, timestamp[, label]}."""
        if self.started is None:
            self.started = time.time()
        scored = self.scorer.score_edge(raw["src"], raw["dst"], raw["timestamp"])

        if scored["is_alert"]:
            score_val = float(scored["anomaly_score"])
            _record_alert_stat(self._alert_nodes, scored["src"], score_val, self.max_summary_entries)
            _record_alert_stat(self._alert_edges, (scored["src"], scored["dst"]), score_val, self.max_summary_entries)

        label = raw.get("label")
        if label is not None:
            label = int(label)
            scored["label"] = label  # attached AFTER scoring; evaluation only
            if scored["is_alert"]:
                self.tp += label == 1
                self.fp += label == 0
            else:
                self.fn += label == 1
                self.tn += label == 0

        self.events += 1
        if scored["is_alert"]:
            self.alerts += 1
        self.last_event = scored
        return scored

    def top_anomalous(self) -> dict:
        """Return bounded top-K source nodes and edges ranked by observed alert count."""
        return {
            "nodes": _top_ranked_nodes(self._alert_nodes, self.top_k),
            "edges": _top_ranked_edges(self._alert_edges, self.top_k),
        }

    def stats(self) -> dict:
        elapsed = (time.time() - self.started) if self.started else 0.0
        labelled = self.tp + self.fp + self.tn + self.fn
        precision = _ratio(self.tp, self.tp + self.fp)
        recall = _ratio(self.tp, self.tp + self.fn)
        f1 = None
        if precision is not None and recall is not None and (precision + recall) > 0:
            f1 = round(2 * precision * recall / (precision + recall), 4)
        return {
            "events_processed": self.events,
            "alerts": self.alerts,
            "alert_rate": _ratio(self.alerts, self.events),
            "tick": self.scorer.current_tick,
            "tick_length_seconds": self.tick_length_seconds,
            "threshold": self.threshold,
            "throughput_eps": round(self.events / elapsed, 1) if elapsed > 0 else 0.0,
            "labelled_events": labelled,
            "evaluation": None if not labelled else {
                "tp": self.tp, "fp": self.fp, "tn": self.tn, "fn": self.fn,
                "precision": precision, "recall": recall, "f1": f1,
                "accuracy": _ratio(self.tp + self.tn, labelled),
            },
            "top_anomalous": self.top_anomalous(),
            "server_time": time.time(),
        }
