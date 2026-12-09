"""MIDAS edge-stream anomaly scorer.

Implements the base MIDAS scoring procedure from:
Bhatia et al., "MIDAS: Microcluster-Based Detector of Anomalies in Edge
Streams", AAAI 2020.

For each edge (u, v) at discrete tick t, maintain Count-Min Sketches for:
  a_uv: occurrences of (u, v) in the current tick
  s_uv: occurrences of (u, v) across all ticks so far

The score is (a_hat - s_hat/t)^2 * t^2 / (s_hat * (t - 1)).
The current-tick sketch is reset at tick boundaries; the total sketch is
cumulative and is NOT decayed. At t=1 there is no historical baseline, so
this implementation returns score 0 for that first tick.
"""
from algorithm.count_min_sketch import CountMinSketch

ANOMALY_THRESHOLD = 3.0  # Operational threshold; not the paper's chi-square guarantee.


class MidasScorer:
    def __init__(self, tick_length_seconds=10, width=2000, depth=5,
                 history_decay=None, anomaly_threshold=ANOMALY_THRESHOLD):
        if tick_length_seconds <= 0:
            raise ValueError("tick_length_seconds must be positive")
        if history_decay not in (None, 1, 1.0):
            raise ValueError(
                "Base MIDAS uses cumulative history without decay; "
                "use history_decay=None"
            )
        if anomaly_threshold < 0:
            raise ValueError("anomaly_threshold must be non-negative")

        self.tick_length_seconds = tick_length_seconds
        self.width, self.depth = width, depth
        self.anomaly_threshold = float(anomaly_threshold)
        self.current_sketch = CountMinSketch(width, depth)
        self.total_sketch = CountMinSketch(width, depth)
        self.start_time = None
        self.current_tick = 0
        self.total_items_added = 0

    def _tick_for_timestamp(self, timestamp):
        timestamp = int(timestamp)
        if self.start_time is None:
            self.start_time = timestamp
        elapsed = max(0, timestamp - self.start_time)
        return max(1, elapsed // self.tick_length_seconds + 1)

    def score_edge(self, src, dst, timestamp):
        timestamp = int(timestamp)
        tick = self._tick_for_timestamp(timestamp)

        if tick > self.current_tick:
            # MIDAS keeps one CMS for current-tick counts and one cumulative CMS.
            self.current_sketch = CountMinSketch(self.width, self.depth)
            self.current_tick = tick

        key = f"{src}->{dst}"
        # Algorithm 1 updates both sketches before querying their estimates.
        self.current_sketch.add(key)
        self.total_sketch.add(key)
        self.total_items_added += 1

        current = self.current_sketch.estimate(key)  # a_hat_uv
        total = self.total_sketch.estimate(key)      # s_hat_uv
        expected = total / tick

        # The paper's statistic has (t - 1) in its denominator. At t=1,
        # there are no previous ticks from which to estimate a baseline.
        if tick <= 1 or total <= 0:
            score = 0.0
        else:
            score = ((current - expected) ** 2) * (tick ** 2) / (total * (tick - 1))

        is_alert = score >= self.anomaly_threshold
        score_rounded = round(float(score), 6)
        expected_rounded = round(float(expected), 6)
        previous = max(0, total - current)

        if tick <= 1:
            decision = "no_baseline"
        elif is_alert:
            decision = "flagged"
        else:
            decision = "not_flagged"

        if tick <= 1:
            explanation = (
                "No prior time tick is available yet, so MIDAS cannot compare "
                "this tick against historical activity."
            )
        elif is_alert:
            explanation = (
                f"This edge appeared {current} time(s) in the current tick, "
                f"versus an expected {expected_rounded:.2f} per tick based on "
                f"{previous} prior occurrence(s); the MIDAS score exceeded "
                f"the configured threshold of {self.anomaly_threshold:.4f}."
            )
        else:
            explanation = (
                f"This edge appeared {current} time(s) in the current tick, "
                f"versus an expected {expected_rounded:.2f} per tick based on "
                f"{previous} prior occurrence(s); the MIDAS score did not "
                "reach the configured alert threshold."
            )

        return {
            "src": str(src),
            "dst": str(dst),
            "timestamp": timestamp,
            "anomaly_score": score_rounded,
            "is_alert": bool(is_alert),
            "tick": int(self.current_tick),
            "current_count": int(current),
            "historical_count": int(total),
            "expected_count": expected_rounded,
            "previous_count": int(previous),   # s_hat - a_hat: occurrences before this tick
            "threshold": self.anomaly_threshold,
            "decision": decision,              # no_baseline | flagged | not_flagged
            "explanation": explanation,
        }
